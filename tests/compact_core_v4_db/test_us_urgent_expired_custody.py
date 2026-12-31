"""Actual native US hard-stop advisory stuck by expired original balance."""
from datetime import timedelta
import os
import unittest
import sqlalchemy as sa

import test_owned_us_session_driver as fixture
from trader.execution_state import SemanticActionIdentity
from trader.compact_core_v4.native_ws_ingress import NativeSubscription

BASELINE=os.getenv("CC_V4_US_STALE_URGENT_BASELINE")=="1"
REASON="US_NATIVE_HARD_STOP_EXPIRED_BALANCE_NO_RESERVATION"


class USUrgentExpiredCustody(unittest.TestCase):
    def setUp(self):
        if os.getenv("CC_V4_ISOLATED_PG")!="1":self.skipTest("actual isolated PG native urgent")
        self.h=fixture.OwnedDriverTest("test_owned_native_workers_with_blocked_stage4")
        self.addCleanup(self.h.doCleanups);self.h.prepare(5)

    def identity(self,symbol):
        c=self.h.c
        return SemanticActionIdentity("practice",c.account,"US",c.us.epoch,"US_STANDARD",
            "cycle-"+symbol,"SELL:HARD_STOP_FULL_EXIT",c.us.trading_date)

    def urgent(self,symbol):
        h=self.h;self.assertEqual(1,h.receive(h.packet(symbol,93)).queued)
        self.assertEqual("QUEUED",h.bridge.dispatch_one(symbol))
        return h.bridge.claim_urgent_native_hard_stop(symbol,term=1,**h.urgent_inputs(symbol))

    def reserve(self,claim,attempt):
        h=self.h;c=h.c;symbol=claim.item.event.symbol;a=h.witnesses[symbol][0]
        return c.runtime.reserve_hard_stop(claim,**a,identity=self.identity(symbol),attempt_id=attempt,
            client_order_key=attempt,writer_term=1,custody_snapshot_id=h.snaps[symbol],verified_fresh_custody=True)

    def row(self,claim):
        c=self.h.c;e=c.runtime._inbox.events
        with c.engine.connect() as db:return db.execute(sa.select(e).where(e.c.identity==claim.identity)).mappings().one()

    def no_attempt(self,symbol,attempt):
        c=self.h.c;rt=c.runtime
        with c.engine.connect() as db:
            for t in (c.g.reservations,c.g.attempts,c.g.dispatch_journal,c.g.ack_bindings,c.g.receipts,c.g.local_no_send,
                      rt._sell.outcomes,rt._buy.outcomes):
                self.assertIsNone(db.execute(sa.select(t.c.attempt_id).where(t.c.attempt_id==attempt)).scalar_one_or_none())
            self.assertIsNone(db.execute(sa.select(c.g.actions.c.action_key).where(c.g.actions.c.action_key==self.identity(symbol).action_key)).scalar_one_or_none())

    def test_actual_stale_custody_then_restart_and_native_fresh_hard_stop(self):
        h=self.h;c=h.c;s=h.symbols[0]
        c.now=h.now=c.now+timedelta(seconds=31)
        stale=self.urgent(s);self.assertIsNotNone(stale.claim);old=stale.claim
        self.assertEqual("CUSTODY_UNPROVEN",self.reserve(old,"stale-never-send").status)
        self.no_attempt(s,"stale-never-send");self.assertEqual([],h.fake.requests)
        row=self.row(old);self.assertTrue(row["urgent_hard"])
        if BASELINE:self.assertEqual("CLAIMED",row["state"]);self.assertEqual(old.token,row["token"])
        else:
            self.assertEqual(("NO_ORDER",REASON,None,None),(row["state"],row["no_order_reason"],row["token"],row["term"]))
            self.assertIsNone(row["coverage_proof"])
        # Exact durable advisory survives a real runtime re-open and source
        # generation restart; no stale authorization or inferred send.
        self.assertTrue(h.s.stop())
        c.restart(h.hp,c.expected);h.wire_start(c.runtime,[NativeSubscription(x,"NASDAQ") for x in h.symbols],term=2)
        c.now=h.now=c.now+timedelta(seconds=1);h.refresh()
        fresh=self.urgent(s)
        if BASELINE:
            self.assertIsNone(fresh.claim);self.assertEqual("CLAIMED",self.row(old)["state"])
        else:
            self.assertIsNotNone(fresh.claim)
            self.assertNotEqual(old.identity,fresh.claim.identity)
            self.assertEqual(REASON,self.row(old)["no_order_reason"])
            ident=h.reserve_send(fresh.claim,"fresh-once","998",bind=False,fill=False)
            self.assertIsNotNone(ident);self.assertEqual(["fresh-once"],h.fake.requests)
            self.assertEqual("ALREADY_LINKED_NO_DISPATCH",self.reserve(fresh.claim,"fresh-once").status)
            self.assertEqual(1,c.count(c.g.dispatch_journal))
        print("US_URGENT_EXPIRED_BALANCE_NATIVE_REPLAY",dict(baseline=BASELINE,old_state=self.row(old)["state"],
            stale_no_attempt=True,restart=True,fresh_claim=fresh.claim is not None,fake_sells=len(h.fake.requests),duplicate=0),flush=True)

    def test_actual_prior_possible_send_retains_new_denied_advisory_and_old_order(self):
        if BASELINE:self.skipTest("candidate only")
        h=self.h;c=h.c;s=h.symbols[0];h.seed_old(s,"old-live","101",bind=True)
        self.assertEqual(["old-live"],h.fake.requests)
        c.now=h.now=c.now+timedelta(seconds=31)
        stale=self.urgent(s);self.assertIsNotNone(stale.claim)
        self.assertEqual("CUSTODY_UNPROVEN",self.reserve(stale.claim,"new-denied").status)
        self.assertEqual("CLAIMED",self.row(stale.claim)["state"])
        self.assertEqual(["old-live"],h.fake.requests);self.assertEqual(1,c.count(c.g.dispatch_journal))
        with c.engine.connect() as db:
            self.assertFalse(db.execute(sa.select(c.g.reservations.c.terminal)
                .where(c.g.reservations.c.attempt_id=="old-live")).scalar_one())
            self.assertEqual(1,db.execute(sa.select(sa.func.count()).select_from(c.g.ack_bindings)
                .where(c.g.ack_bindings.c.attempt_id=="old-live")).scalar_one())

    def test_corrupt_original_balance_proof_never_retired_as_exact_expiry(self):
        if BASELINE:self.skipTest("candidate only")
        h=self.h;c=h.c;s=h.symbols[0];t=c.g.custody
        with c.engine.begin() as db:
            pr=db.execute(sa.select(t.c.account_source_proof).where(t.c.symbol==s)).scalar_one()
            db.execute(t.update().where(t.c.symbol==s).values(account_source_proof=pr|{"source_digest":"f"*64}))
        c.now=h.now=c.now+timedelta(seconds=31)
        stale=self.urgent(s);self.assertIsNotNone(stale.claim)
        self.assertEqual("CUSTODY_UNPROVEN",self.reserve(stale.claim,"corrupt-never-send").status)
        self.assertEqual("CLAIMED",self.row(stale.claim)["state"]);self.no_attempt(s,"corrupt-never-send")
        self.assertEqual([],h.fake.requests)

    def test_orphan_economic_application_and_receipt_client_keys_keep_advisory(self):
        if BASELINE:self.skipTest("candidate only")
        from trader.settlement.schema import applications,evidence
        h=self.h;c=h.c;s=h.symbols[0];s2=h.symbols[1]
        attempt="orphan-application-client"
        base=dict(env="practice",market="US",account_scope=c.account,trading_epoch_id=c.us.epoch,
            strategy_owner="US_STANDARD",position_cycle_id="prior-cycle",
            client_order_key=attempt,broker_trade_date=c.us.trading_date,exchange="NASDAQ",side="SELL",currency="USD")
        with c.engine.begin() as db:
            db.execute(applications.insert().values(**base,settlement_key="fixture-orphan-economic",requested_qty=10))
            db.execute(evidence.insert().values(**(base|{"client_order_key":"orphan-evidence-client"}),
                evidence_id="fixture-orphan-evidence",settlement_key="orphan-key",evidence_type="NATIVE",
                evidence_digest="d"*64,confirmed_cumulative_qty=0))
            db.execute(c.g.receipts.insert().values(digest="e"*64,market="US",account=c.account,symbol=s2,
                attempt_id="different-orphan-receipt",state="APPLIED",body={"observation":{"client_order_key":"orphan-receipt-client"}}))
        c.now=h.now=c.now+timedelta(seconds=31)
        for symbol,key in zip(h.symbols[:3],(attempt,"orphan-evidence-client","orphan-receipt-client")):
            claim=self.urgent(symbol).claim;self.assertIsNotNone(claim)
            self.assertEqual("CUSTODY_UNPROVEN",self.reserve(claim,key).status)
            self.assertEqual("CLAIMED",self.row(claim)["state"]);self.no_attempt(symbol,key)
        self.assertEqual([],h.fake.requests)

    def test_retained_original_roster_changed_quantity_or_new_failure_never_disposed(self):
        if BASELINE:self.skipTest("candidate only")
        h=self.h;c=h.c;s=h.symbols[0];poll=c.g.balance_poll_state;t=c.g.custody
        with c.engine.begin() as db:
            pr=db.execute(sa.select(t.c.account_source_proof).where(t.c.symbol==s)).scalar_one()
            db.execute(t.update().where(t.c.symbol==s).values(holding=11,orderable=10,
                account_source_proof=pr|{"holding":11}))
        c.now=h.now=c.now+timedelta(seconds=31)
        claim=self.urgent(s).claim;self.assertIsNotNone(claim)
        self.assertEqual("CUSTODY_UNPROVEN",self.reserve(claim,"roster-mismatch").status)
        self.assertEqual("CLAIMED",self.row(claim)["state"]);self.no_attempt(s,"roster-mismatch")
        with c.engine.begin() as db:
            db.execute(poll.update().where(poll.c.market=="US").values(failures=1))
        s=h.symbols[1];claim=self.urgent(s).claim;self.assertIsNotNone(claim)
        self.assertEqual("CUSTODY_UNPROVEN",self.reserve(claim,"newer-source-failure").status)
        self.assertEqual("CLAIMED",self.row(claim)["state"]);self.no_attempt(s,"newer-source-failure")
        self.assertEqual([],h.fake.requests)
