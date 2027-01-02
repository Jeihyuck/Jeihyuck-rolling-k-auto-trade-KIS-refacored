"""Validation-only: exact approved V4 TP target and cancel gaps; no source changes."""
import json
from datetime import timedelta
from decimal import Decimal
import unittest

import sqlalchemy as sa
from test_kr_tp_stage_ledger import KRExactTPStages
from test_kr_session_gate import at
from trader.compact_core_v4.decision_payload import decode, encode
from trader.compact_core_v4.kr_pb1_native_proposal import propose_pb1_protection
from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery, TerminalCancellationEvidence, CancellationCustodyWitness
from trader.settlement.schema import applications, evidence


class OriginalKRTP1CommonAudit(unittest.TestCase):
    setUp=KRExactTPStages.setUp
    tearDown=KRExactTPStages.tearDown
    connect=KRExactTPStages.connect
    count=KRExactTPStages.count
    restart=KRExactTPStages.restart
    position=KRExactTPStages.position
    contract=KRExactTPStages.contract
    claim=KRExactTPStages.claim
    reserve=KRExactTPStages.reserve
    arm=KRExactTPStages.arm
    updated=KRExactTPStages.updated
    ledger=KRExactTPStages.ledger
    propose=KRExactTPStages.propose
    original_fill=KRExactTPStages.original_fill
    refresh=KRExactTPStages.refresh
    symbol=KRExactTPStages.symbol

    def _first_proposal(self, claim):
        ledger=self.ledger()
        return propose_pb1_protection(
            claim.item, holdings=self.hp, position=self.position(self.symbol),
            contract=self.contract(self.symbol), stage_states=ledger.states,
            native_tick_id="native-tick-1", native_mark=float(claim.item.quote.bid),
            native_price_field="bid", now=self.now, max_quote_age=timedelta(seconds=30),
            verified_quote_owner=True, verified_native_policy=True,
            verified_stage_state=True, unresolved_sell=False, other_safety_exit=False,
            order_type="MARKET", stage_ledger_digest=ledger.digest)

    def _assert_first_decision_no_target(self, claim, proof):
        self.assertEqual("KR_NATIVE_PROTECTION_PROPOSED",proof.status)
        self.assertEqual(2,proof.proof.qty)
        blocked=self.reserve(claim,"first-blocked",custody_snapshot_id="not-current")
        self.assertEqual("CUSTODY_UNPROVEN",blocked.status)
        self.assertEqual(0,self.count(self.g.actions))
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertEqual(0,self.count(self.rt._sell.outcomes))
        ev=self.rt._inbox.events
        with self.engine.connect() as c:
            row=c.execute(sa.select(ev).where(ev.c.identity==claim.identity)).mappings().one()
        self.assertEqual(("NO_ORDER","CUSTODY_UNPROVEN"),(row["state"],row["no_order_reason"]))
        self.assertEqual(Decimal(108),decode(row["payload"],row["digest"]).quote.bid)
        self.assertEqual(encode(claim.item)[1],row["digest"])
        return row["digest"]

    def test_first_valid_native_tp_decision_blocked_before_reservation_has_no_frozen_target(self):
        self.now=at(12,57)
        claim=self.claim(self.symbol,108,1)
        first=self._first_proposal(claim)
        first_digest=self._assert_first_decision_no_target(claim,first)
        self.restart()
        self.now+=timedelta(seconds=1)
        claim2=self.claim(self.symbol,111,2)
        out=self.reserve(claim2,"second-valid")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(out.status,out.qty))
        with self.engine.connect() as c:
            a=c.execute(sa.select(self.g.actions)).mappings().one()
            row=c.execute(sa.select(self.rt._sell.outcomes)).mappings().one()
            event=c.execute(sa.select(self.rt._inbox.events).where(self.rt._inbox.events.c.identity==claim2.identity)).mappings().one()
            first_row=c.execute(sa.select(self.rt._inbox.events).where(self.rt._inbox.events.c.identity==claim.identity)).mappings().one()
        self.assertEqual(("NO_ORDER","CUSTODY_UNPROVEN",first_digest),(first_row["state"],first_row["no_order_reason"],first_row["digest"]))
        self.assertEqual(2,a["target_qty"])
        self.assertEqual(claim2.identity,row["identity"])
        self.assertNotEqual(first_digest,row["digest"])
        self.assertEqual(Decimal(111),decode(event["payload"],event["digest"]).quote.bid)
        # Existing event history retains original quote/reason but no first target
        # or market classification witness. New target freezes only on reservation.
        self.assertEqual(0,self.count(self.g.ack_bindings))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        self.assertEqual(0,self.count(applications))
        print("COMMON_FIRST_VALID_BASELINE",json.dumps({"first_bid":108,"first_valid_native_target":2,
            "first_status":"CUSTODY_UNPROVEN","first_action_reservation_outcome":0,
            "second_bid":111,"retained_action_target":2,"target_event":"second",
            "first_event_retained":True,"fake_posts":0},sort_keys=True))

    def test_native_tp_partial_then_exact_cancel_preserves_target_but_no_standard_retry(self):
        self.now=at(12,57)
        out=self.propose(1,10,"snap",108)
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",2),(out.status,out.qty))
        self.original_fill(out,1,"snap",partial=True)  # exact original fake send + raw KIS-shaped book, qty1
        with self.engine.connect() as c:
            a=c.execute(sa.select(self.g.actions)).mappings().one()
            ack=c.execute(sa.select(self.g.ack_bindings)).mappings().one()
            custody=c.execute(sa.select(self.g.custody).where(self.g.custody.c.market=="KR",
                self.g.custody.c.account==self.account,self.g.custody.c.symbol==self.symbol)).mappings().one()
        self.assertEqual((2,1,1,"tp1"),(a["target_qty"],a["cumulative_filled_qty"],
            a["remaining_target_qty"],a["active_attempt_id"]))
        self.assertEqual(9,custody["holding"])
        open_claim=self.propose(2,9,"snap",108)
        self.assertNotEqual("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",open_claim.status)
        # Isolated authoritative cancellation fixture; not original real KIS network evidence.
        witness=CancellationCustodyWitness(1,custody["revision"],custody["snapshot_id"],9,Decimal(108),ack["proof_digest"])
        p=TerminalCancellationEvidence(ack["broker_order_no"],"synthetic-cancel-1",ack["client_key"],
            self.scope.trading_date,ack["exchange"],2,1,1,0,"synthetic-terminal-cancel",True,witness)
        recovery=IsolatedCancelRecovery(self.g)
        self.assertEqual("CANCEL_PROVEN_RESERVATION_TERMINAL_REFRESH_REQUIRED",recovery.apply(
            identity=out.identity,symbol=self.symbol,attempt_id=out.attempt_id,proof=p))
        self.refresh("snap","post-cancel",9)
        self.restart()
        ledger=self.ledger()
        self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",ledger.status)
        retry=self.propose(3,9,"post-cancel",108)
        self.assertEqual("KR_NATIVE_STAGE_TERMINAL_UNPROVEN",retry.status)
        # Lower original common gateway cannot bypass the known remaining claim.
        lower=self.g.reserve_sell(scope=self.scope,identity=out.identity,symbol=self.symbol,attempt_id="lower-direct",
            client_order_key="client-lower",qty=1,writer_term=1,custody_snapshot_id="post-cancel",
            verified_fresh_custody=True,_kr_expected_custody=(9,9))
        self.assertEqual("SEMANTIC_CLAIM_BLOCKED",lower.status)
        with self.engine.connect() as c:
            a=c.execute(sa.select(self.g.actions)).mappings().one()
            r=c.execute(sa.select(self.g.reservations)).mappings().one()
            app=c.execute(sa.select(applications)).mappings().one()
        self.assertEqual((2,1,1,None,"PARTIALLY_SATISFIED"),(a["target_qty"],a["cumulative_filled_qty"],
            a["remaining_target_qty"],a["active_attempt_id"],a["action_state"]))
        self.assertEqual((2,1,True),(r["requested"],r["filled"],r["terminal"]))
        self.assertEqual((1,Decimal(108)),(app["applied_qty"],app["applied_notional"]))
        self.assertEqual(1,self.count(self.g.attempts))
        self.assertEqual(1,self.count(self.g.dispatch_journal))
        print("COMMON_PARTIAL_CANCEL_BASELINE",json.dumps({"target":2,"filled":1,"active_attempt_before_cancel":True,
            "open_duplicate":0,"cancelled":1,"remaining":1,"after_restart_stage":ledger.status,
            "native_retry":retry.status,"lower_retry":lower.status,"fake_posts":1,"economics_qty":1,
            "economics_notional":108,"attempt_count":1},sort_keys=True))


if __name__=="__main__":
    unittest.main(verbosity=2)
