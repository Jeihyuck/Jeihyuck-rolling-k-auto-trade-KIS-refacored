"""Exact original Runner prior-stage evidence before runtime wiring."""
from dataclasses import replace
from datetime import date
from decimal import Decimal
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.us_runner_native_proposal import propose_us_runner,runner_identity
from trader.compact_core_v4.us_runner_stage_ledger import read_runner_stages
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.settlement.schema import applications
from tests.compact_core_v4.test_us_runner_native_proposal import runner_inputs
import test_us_pb1_hold_runtime as fixture
import test_us_session_runtime as receipts


class USRunnerStageLedger(unittest.TestCase):
    def setUp(self):
        fixture.USPB1HoldRuntime.setup_case(self,3)
        self.sym=self.symbols[0]
        self.item,self.args=runner_inputs(self.s,symbol=self.sym,cycle="cycle-"+self.sym)
        self.stage=self.args["stage"]
    def tearDown(self):fixture.USPB1HoldRuntime.cleanup_case(self)
    def ledger(self,**changes):
        a=dict(scope=self.s,symbol=self.sym,cycle=self.stage.cycle,native_lifecycle=self.stage.native_lifecycle,
            portfolio_epoch=self.stage.portfolio_epoch,contract_sha=self.stage.contract_sha,
            outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events)|changes
        with self.engine.connect() as c:return read_runner_stages(c,self.g,**a)
    def reserve_fixture(self,proof=True):
        # The next PR connects the typed proof atomically. This isolated
        # fixture synthesizes exactly the durable linkage to test the reader.
        stage=self.ledger()
        e=replace(self.item.event,source_at=self.now,observed_at=self.now)
        q=replace(self.item.quote,event=e)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q))
        c=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        a=self.args|dict(stage=stage,holdings=self.hp,now=self.now)
        d=propose_us_runner(c.item,**a)
        self.assertEqual("US_RUNNER_PROPOSED",d.status);p=d.proof
        out=self.rt._sell.reserve_then_complete(c,identity=p.identity,attempt_id="runner-part",
             client_order_key="runner-part-client",qty=p.qty,writer_term=1,custody_snapshot_id="snap",
             verified_fresh_custody=True)
        self.assertEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",out.status)
        if proof:
            data=p.payload()
            with self.engine.begin() as db:db.execute(self.g.us_runner_proofs.insert().values(
                attempt_id="runner-part",account=self.account,cycle=p.identity.lifecycle_id,
                stage=p.stage,payload=data,proof_digest=data["digest"]))
        return p
    def settle(self,p):
        permit=self.rt.arm_sell(identity=p.identity,symbol=self.sym,attempt_id="runner-part",writer_term=1,
              custody_snapshot_id="snap",verified_fresh_quote=True)
        self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_OBSERVED",self.rt.dispatch_sell_fake(permit,FakeTransport(),verified_fresh_quote=True))
        self.assertEqual("ACK_BOUND_NO_DISPATCH",receipts.ack(self.rt,p.identity,self.sym,"runner-part",
            "runner-part-client","us-runner-order","SELL"))
        obs=receipts.receipt(p.identity,"runner-part-client","us-runner-order","SELL",5,5,"104.50")
        d=self.rt.receipts.receive(identity=p.identity,symbol=self.sym,attempt_id="runner-part",observation=obs,authoritative_fill=True)
        self.assertEqual("APPLIED",self.rt.receipts.drain(d))
        return d
    def test_absent_active_done_across_day_epoch_and_wrong_original_economics(self):
        self.assertEqual(("NOT_TRIGGERED","NOT_TRIGGERED"),(self.ledger().partial,self.ledger().final))
        p=self.reserve_fixture();self.assertEqual("ACTIVE_ORDER",self.ledger().partial)
        receipt=self.settle(p)
        done=self.ledger()
        self.assertEqual(("DONE","NOT_TRIGGERED"),(done.partial,done.final))
        tomorrow=replace(self.s,trading_date=date(2026,12,28),epoch="next")
        self.assertEqual("DONE",self.ledger(scope=tomorrow).partial)
        self.assertEqual("BLOCKED",self.ledger(scope=tomorrow,portfolio_epoch="different").partial)
        self.assertEqual("BLOCKED",self.ledger(scope=tomorrow,contract_sha="f"*64).partial)
        self.assertEqual("NOT_TRIGGERED",self.ledger(scope=tomorrow,cycle="new-cycle").partial)
        with self.engine.begin() as db:db.execute(applications.update().values(applied_notional=Decimal("522.49")))
        self.assertEqual("BLOCKED",self.ledger(scope=tomorrow).partial)
        with self.engine.begin() as db:
            db.execute(applications.update().values(applied_notional=Decimal("522.50")))
            db.execute(self.g.receipts.update().where(self.g.receipts.c.digest==receipt).values(state="PENDING"))
        self.assertEqual("BLOCKED",self.ledger().partial)

    def test_raw_runner_action_without_native_proof_never_becomes_done(self):
        self.reserve_fixture(proof=False)
        self.assertEqual("BLOCKED",self.ledger().partial)
