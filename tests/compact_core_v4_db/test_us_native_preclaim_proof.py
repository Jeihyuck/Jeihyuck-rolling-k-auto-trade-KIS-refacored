"""Actual preclaim proof: old native generation, untouched versus started."""
from datetime import timedelta
from hashlib import sha256
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.preio_fence import FakeTransport
import test_pb1_fair_dispatch as fair
import test_us_pb1_hold_runtime as fixture


def count(db,t,where=None):
    q=sa.select(sa.func.count()).select_from(t)
    return db.execute(q if where is None else q.where(where)).scalar_one()


class NativePreclaimProof(fair.FairDispatch):
    def next_owner(self):
        self.assertTrue(self.s.stop());self.now+=timedelta(minutes=123)
        self.wire_start(self.rt,self.subs,term=2,cap=64)

    def stale_row(self,symbol):
        e=self.rt._inbox.events
        with self.engine.connect() as db:return db.execute(sa.select(e).where(e.c.symbol==symbol,e.c.state.in_(("PENDING","CLAIMED","QUOTE_EXPIRED")))).mappings().all()

    def healthy_sibling(self,symbol):
        self.native_quote(symbol,"93")
        result=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1)
        self.assertEqual(("CLAIMED",symbol),(result.status,result.claim.item.event.symbol))
        fake=FakeTransport("lost_ack");self.hard(result.claim,fake);self.assertEqual([symbol],fake.requests)
        with self.engine.connect() as db:
            self.assertEqual(1,count(db,self.g.reservations));self.assertEqual(1,count(db,self.g.dispatch_journal))

    def test_untouched_retired_generation_no_new_same_symbol_source(self):
        self.start(5)
        try:
            from trader.compact_core_v4.us_stale_generation_advisory import IsolatedUSNativePreclaim
            with self.assertRaises(ValueError):IsolatedUSNativePreclaim(object())
            symbol=self.symbols[0];self.native_quote(symbol,"100")
            self.next_owner()
            self.assertIsNone(self.gate.read(self.scope,symbol,now=self.now,max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=True))
            self.assertEqual("STALE_NATIVE_CLAIM_RETIRED",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
            row=self.stale_row(symbol)[0]
            self.assertEqual(("QUOTE_EXPIRED","US_PB1_NATIVE_GENERATION_RETIRED_NOT_EVALUATED",False,False,None,None,None,None),
                tuple(row[k] for k in ("state","no_order_reason","us_protection_started","urgent_hard","token","term","coverage_proof","coverage_digest")))
            with self.engine.connect() as db:
                self.assertEqual(0,count(db,self.g.reservations));self.assertEqual(0,count(db,self.g.dispatch_journal))
            self.healthy_sibling(self.symbols[1])
            print("UNSTARTED_NATIVE_PRECLAIM",dict(untouched=True,no_new_source=True,explicit_expired=True,positive_coverage=False,healthy_fake=1,duplicate=0),flush=True)
        finally:self.end()

    def test_previously_started_requeued_old_claim_stays_fenced(self):
        self.start(5)
        try:
            symbol=self.symbols[0];self.native_quote(symbol,"100")
            claim=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
            self.assertIsNotNone(claim);self.assertTrue(self.rt._inbox.finish(claim,retry=True))
            self.next_owner()
            self.assertEqual("STALE_NATIVE_CLAIM_UNCERTAIN",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
            row=self.stale_row(symbol)[0]
            self.assertEqual(("CLAIMED",True,None,None),(row["state"],row["us_protection_started"],row["no_order_reason"],row["coverage_proof"]))
            self.healthy_sibling(self.symbols[1])
            print("STARTED_NATIVE_PRECLAIM_FENCED",dict(actual_prior_claim=True,retry=True,old_claim_retained=True,healthy_fake=1,duplicate=0),flush=True)
        finally:self.end()

    def test_actual_urgent_requeued_old_claim_stays_fenced(self):
        self.start(5)
        try:
            symbol=self.symbols[0];self.native_quote(symbol,"100")
            old=self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).claim
            self.now+=timedelta(seconds=1);self.native_quote(symbol,"93")
            saved=self.s;self.s=self.scope
            try:_,a,_,_=fixture.USPB1HoldRuntime.inputs(self,symbol,93)
            finally:self.s=saved
            urgent=self.bridge.claim_urgent_native_hard_stop(symbol,term=1,**a)
            self.assertEqual("CLAIMED_URGENT_HARD_STOP",urgent.status)
            self.assertFalse(self.rt._inbox.finish(old))
            self.assertTrue(self.rt._inbox.finish(urgent.claim,retry=True))
            self.next_owner()
            self.assertEqual("STALE_NATIVE_CLAIM_UNCERTAIN",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
            row=next(r for r in self.stale_row(symbol) if r["identity"]==urgent.claim.identity)
            self.assertEqual(("CLAIMED",True,True,None),(row["state"],row["us_protection_started"],row["urgent_hard"],row["coverage_proof"]))
            self.healthy_sibling(self.symbols[1])
            print("URGENT_NATIVE_PRECLAIM_FENCED",dict(actual_urgent=True,retry=True,old_claim_retained=True,healthy_fake=1,duplicate=0),flush=True)
        finally:self.end()

    def test_unknown_physical_generation_never_inferred_untouched(self):
        self.start(5)
        try:
            symbol=self.symbols[0];self.native_quote(symbol,"100")
            gen=self.s.owner.generation;self.next_owner()
            with self.engine.begin() as db:
                t=self.registry.generations
                db.execute(t.delete().where(t.c.key==self.registry.key(self.scope),t.c.generation_key==sha256(gen.encode()).hexdigest()))
            self.assertEqual("STALE_NATIVE_CLAIM_UNCERTAIN",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
            row=self.stale_row(symbol)[0];self.assertEqual("CLAIMED",row["state"]);self.assertIsNone(row["no_order_reason"])
            self.healthy_sibling(self.symbols[1])
            print("UNKNOWN_GENERATION_PRECLAIM_FENCED",dict(history_missing=True,old_claim_retained=True,healthy_fake=1,duplicate=0),flush=True)
        finally:self.end()

    def test_orphan_native_marker_no_untouched_release(self):
        self.start(5)
        try:
            symbol=self.symbols[0];self.native_quote(symbol,"100");self.next_owner()
            t=self.buy.native_us_terminal_cash;account=sha256(self.scope.account.encode()).hexdigest()
            with self.engine.begin() as db:
                db.execute(t.insert().values(attempt_id="orphan-native-marker",market="US",account=account,epoch=self.scope.epoch,
                    symbol=symbol,action_key="a"*64,writer_term=1,snapshot_id="bad-marker",proof_digest="b"*64,
                    source_digest="c"*64,receipt_digest="d"*64,proof_body={"orphan":True}))
            self.assertEqual("STALE_NATIVE_CLAIM_UNCERTAIN",self.bridge.claim_protection(Lane.PB1_PROTECTION,term=1).status)
            row=self.stale_row(symbol)[0];self.assertEqual("CLAIMED",row["state"]);self.assertIsNone(row["no_order_reason"])
            self.healthy_sibling(self.symbols[1])
            print("ORPHAN_NATIVE_MARKER_PRECLAIM_FENCED",dict(orphan=True,old_claim_retained=True,healthy_fake=1,duplicate=0),flush=True)
        finally:self.end()


for _name in dir(fair.FairDispatch):
    if _name.startswith("test_"):setattr(NativePreclaimProof,_name,None)
