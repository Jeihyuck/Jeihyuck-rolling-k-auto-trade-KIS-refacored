"""Independent urgent US hard-stop scheduling under same-symbol backpressure.

No old quote deletion, no release of potentially sent orders, no real KIS.
"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import timedelta
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.execution_state import SemanticActionIdentity
import test_us_pb1_hold_runtime as fixture


class USUrgentHardStop(unittest.TestCase):
    def setUp(self):fixture.USPB1HoldRuntime.setup_case(self,3)
    def tearDown(self):fixture.USPB1HoldRuntime.cleanup_case(self)
    inputs=fixture.USPB1HoldRuntime.inputs
    hard=fixture.USPB1HoldRuntime.hard
    def urgent(self,q,a):
        return self.rt.claim_urgent_hard_stop(q,term=1,**a)
    def test_full_symbol_queue_preempt_unlinked_worker_without_discard_or_duplicate(self):
        sym,other=self.symbols[:2]
        q1,a1,_,_=self.inputs(sym,93,1)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q1))
        old=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.now+=timedelta(milliseconds=100)
        q2,_,_,_=self.inputs(sym,94,2)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(q2))
        self.now+=timedelta(milliseconds=100)
        q3,a3,_,_=self.inputs(sym,92,3)
        self.assertEqual(("SYMBOL_BACKPRESSURE",),self.rt.offer_quote(q3))
        # A different source cannot steal a previously claimed native event.
        foreign=replace(q3,event=replace(q3.event,generation="other"))
        self.assertEqual("US_URGENT_NOT_PROVEN_OR_BUSY",self.urgent(foreign,a3).status)
        # An ordinary HOLD price is never eligible for the special slot.
        hold,ha,_,_=self.inputs(sym,100,3)
        self.assertEqual("US_URGENT_NOT_PROVEN_OR_BUSY",self.urgent(hold,ha).status)
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(lambda _:self.urgent(q3,a3),range(2)))
        self.assertCountEqual(["CLAIMED_URGENT_HARD_STOP","US_URGENT_NOT_PROVEN_OR_BUSY"],[x.status for x in results])
        urgent=next(x.claim for x in results if x.claim is not None)
        # First worker's old permit was only advisory. Its exact token is
        # fenced before any reservation; the old data is still PENDING.
        identity=SemanticActionIdentity("practice",self.account,"US",self.s.epoch,"US_STANDARD",
            "cycle-"+sym,"SELL:HARD_STOP_FULL_EXIT",self.s.trading_date)
        stale=self.rt.reserve_hard_stop(old,**a1,identity=identity,attempt_id="old",client_order_key="old",
            writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertEqual("ADVISORY_CLAIM_STALE",stale.status)
        self.assertFalse(self.rt._inbox.finish(old))
        # The emergency slot is separate from ordinary symbol capacity.
        q4,a4,_,_=self.inputs(sym,91,4)
        self.assertEqual("US_URGENT_NOT_PROVEN_OR_BUSY",self.urgent(q4,a4).status)
        self.assertEqual(("SYMBOL_BACKPRESSURE",),self.rt.offer_quote(q4))
        oq,oa,_,_=self.inputs(other,93)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(oq))
        other_claim=self.rt.claim_next(Lane.PB1_PROTECTION,term=1).claim
        self.assertEqual(other,other_claim.item.event.symbol)
        fake=FakeTransport("lost_ack")
        p=self.hard(urgent,a3,"urgent");self.assertIsNotNone(p)
        self.assertEqual("FAKE_ACK_LOST",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.rt.dispatch_sell_fake(p,fake,verified_fresh_quote=True))
        self.assertEqual(["urgent"],fake.requests)
        # Another original hard-stop price cannot resend over uncertain ACK.
        newer=self.urgent(q4,a4).claim
        self.assertIsNotNone(newer)
        result=self.rt.reserve_hard_stop(newer,**a4,identity=identity,attempt_id="newer",client_order_key="newer",
            writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True)
        self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",result.status)
        with self.engine.connect() as db:
            rows=db.execute(sa.select(self.rt._inbox.events.c.state,self.rt._inbox.events.c.urgent_hard).where(
                self.rt._inbox.events.c.symbol==sym).order_by(self.rt._inbox.events.c.id)).all()
            self.assertEqual([("PENDING",False),("PENDING",False),("DONE",True),("CLAIMED",True)],rows)
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(self.g.reservations)).scalar_one())
    def test_stale_or_unauthenticated_hard_does_not_claim(self):
        q,a,_,_=self.inputs(self.symbols[0],93)
        self.assertEqual("US_URGENT_NOT_PROVEN_OR_BUSY",self.urgent(q,a|{"evidence":a["evidence"]|{"verified_quote_owner":False}}).status)
        self.now+=timedelta(seconds=6)
        self.assertEqual("US_URGENT_NOT_PROVEN_OR_BUSY",self.urgent(q,a).status)
        with self.engine.connect() as db:
            self.assertEqual(0,db.execute(sa.select(sa.func.count()).select_from(self.rt._inbox.events)).scalar_one())
