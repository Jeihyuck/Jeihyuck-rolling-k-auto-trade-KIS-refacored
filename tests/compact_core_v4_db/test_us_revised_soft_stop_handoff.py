from dataclasses import replace
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.decision_events import Lane
from tests.compact_core_v4.test_us_revised_soft_stop import revised_soft_fixture
import test_us_soft_stop_handoff as base

class RevisedSoftHandoff(base.SoftStopHandoff):
    # Reuse the actual durable first-fill, custody and residual replay.
    def prepare(self,*,partial=False,qty=10,seq=1,prior="first-key",snapshot="snap"):
        item,args,w=revised_soft_fixture(self.scope,96,orderable=qty,qty=qty,
            count=3 if partial else 2,partial=partial,symbol="A")
        event=replace(item.event,sequence=seq)
        item=replace(item,event=event,quote=replace(item.quote,event=event))
        self.assertEqual("QUEUED",self.inbox.offer(item))
        claim=self.inbox.claim_next(self.scope,Lane.PB1_PROTECTION,term=1)
        ident=SemanticActionIdentity("practice",self.account,"US","epoch","US_STANDARD","cycle",
            "SELL:PERSISTENT_SOFT_STOP_FULL_EXIT" if partial else "SELL:SOFT_STOP_LOSS",self.scope.trading_date)
        r=dict(identity=ident,attempt_id="final" if partial else "first",
            client_order_key="final-key" if partial else "first-key",writer_term=1,
            custody_snapshot_id=snapshot,verified_fresh_custody=True)
        if partial:
            w["row"]["state"]["soft_stop_execution"]["client_order_key"]=prior
        return claim,args|{"risk_witness":w},r

    def test_old_count_never_creates_reservation(self):
        claim,args,r=self.prepare()
        args["risk_witness"]["row"]["state"]["soft_stop_policy_revision"]="older"
        self.assertEqual("US_SOFT_STOP_EVIDENCE_UNPROVEN",self.handoff.reserve_us_soft_stop(claim,**args,**r).status)
        self.assertEqual(0,self.count(self.g.reservations))
