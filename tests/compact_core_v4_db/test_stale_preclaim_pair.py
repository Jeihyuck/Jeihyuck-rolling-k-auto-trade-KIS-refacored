"""Exact detached predecessor comparison for stale native advisory scope."""
import os
from datetime import timedelta
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport
import test_pb1_fair_dispatch as fair
import test_us_pb1_hold_runtime as fixture

class NativeStalePaired(fair.FairDispatch):
    def setUp(self):
        self.baseline=os.environ.get("CC_V4_STALE_PRECLAIM_BASELINE")=="1"
        self.n=int(os.environ.get("CC_V4_BALANCE_CADENCE_LOAD","5"))
        self.start(self.n)

    def tearDown(self):self.end()

    def row(self,identity):
        e=self.rt._inbox.events
        with self.engine.connect() as db:return db.execute(sa.select(e).where(e.c.identity==identity)).mappings().one()

    def source_identity(self,symbol):
        e=self.rt._inbox.events
        with self.engine.connect() as db:return db.execute(sa.select(e.c.identity).where(e.c.symbol==symbol,e.c.state=="PENDING")).scalar_one()

    def next_owner(self):
        self.assertTrue(self.s.stop());self.now+=timedelta(minutes=123)
        self.wire_start(self.rt,self.subs,term=2,cap=64)

    def healthy(self,symbol,prior_count=0):
        self.native_quote(symbol,"93")
        current=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual(("CLAIMED",symbol),(current.status,current.claim.item.event.symbol))
        fake=FakeTransport("lost_ack");self.hard(current.claim,fake)
        self.assertEqual([symbol],fake.requests)
        with self.engine.connect() as db:
            for table in (self.g.reservations,self.g.dispatch_journal):
                self.assertEqual(prior_count+1,db.execute(sa.select(sa.func.count()).select_from(table)).scalar_one())

    def test_detached_untouched_without_current_same_symbol_source(self):
        symbol=self.symbols[0];self.native_quote(symbol,"100");identity=self.source_identity(symbol)
        self.next_owner()
        self.assertIsNone(self.gate.read(self.scope,symbol,now=self.now,max_source_age=timedelta(seconds=5),
            max_observed_age=timedelta(seconds=5),require_two_sided=True))
        result=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("STALE_NATIVE_CLAIM_RETIRED",result.status)
        row=self.row(identity)
        self.assertEqual("DONE" if self.baseline else "QUOTE_EXPIRED",row["state"])
        self.assertEqual(None if self.baseline else "US_PB1_NATIVE_GENERATION_RETIRED_NOT_EVALUATED",row["no_order_reason"])
        self.assertIsNone(row["coverage_proof"]);self.assertIsNone(row["coverage_digest"])
        self.assertIsNone(row["token"]);self.assertIsNone(row["term"])
        if not self.baseline:self.assertIs(row["us_protection_started"],False)
        self.healthy(self.symbols[1])
        print("STALE_PRECLAIM_PAIR_UNTOUCHED",dict(load=self.n,baseline=self.baseline,old_generic_done=self.baseline,
            exact_untouched_expired=not self.baseline,new_same_symbol_quote=False,healthy_fake=1,duplicate=0),flush=True)

    def test_detached_previously_started_without_successor_retained(self):
        symbol=self.symbols[0];self.native_quote(symbol,"100")
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        self.assertIsNotNone(claim)
        self.assertTrue(self.rt._inbox.finish(claim,retry=True))
        self.next_owner()
        result=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("STALE_NATIVE_CLAIM_RETIRED" if self.baseline else "STALE_NATIVE_CLAIM_UNCERTAIN",result.status)
        row=self.row(claim.identity)
        self.assertEqual("DONE" if self.baseline else "CLAIMED",row["state"])
        self.assertIsNone(row["coverage_proof"]);self.assertIsNone(row["no_order_reason"])
        if not self.baseline:
            self.assertIs(row["us_protection_started"],True);self.assertIsNotNone(row["token"])
        self.healthy(self.symbols[1])
        print("STALE_PRECLAIM_PAIR_STARTED",dict(load=self.n,baseline=self.baseline,old_generic_done=self.baseline,
            prior_claim_retained=not self.baseline,healthy_fake=1,duplicate=0),flush=True)

    def test_detached_actual_possible_send_preserved_even_legacy_requeue(self):
        symbol=self.symbols[0];self.native_quote(symbol,"93")
        claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
        prior=FakeTransport("lost_ack");self.hard(claim,prior)
        self.assertEqual([symbol],prior.requests)
        self.assertEqual("DONE",self.row(claim.identity)["state"])
        e=self.rt._inbox.events
        # Deliberate adversarial legacy requeue, not claimed to originate in
        # today's atomic handoff. Exact prior action/receipt/dispatch remains.
        with self.engine.begin() as db:
            self.assertEqual(1,db.execute(e.update().where(e.c.identity==claim.identity)
                .values(state="PENDING",token=None,term=None)).rowcount)
        self.next_owner()
        result=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual("STALE_NATIVE_CLAIM_RETIRED" if self.baseline else "STALE_NATIVE_CLAIM_UNCERTAIN",result.status)
        row=self.row(claim.identity)
        self.assertEqual("DONE" if self.baseline else "CLAIMED",row["state"])
        self.assertIsNone(row["no_order_reason"]);self.assertIsNone(row["coverage_proof"])
        self.healthy(self.symbols[1],prior_count=1)
        self.assertEqual([symbol],prior.requests)
        print("STALE_PRECLAIM_PAIR_POSSIBLE_SEND",dict(load=self.n,baseline=self.baseline,old_generic_done=self.baseline,
            prior_claim_retained=not self.baseline,actual_possible_send=True,adversarial_requeue=True,
            prior_fake=1,healthy_fake=1,duplicate=0),flush=True)

for _name in dir(fair.FairDispatch):
    if _name.startswith("test_"):setattr(NativeStalePaired,_name,None)
