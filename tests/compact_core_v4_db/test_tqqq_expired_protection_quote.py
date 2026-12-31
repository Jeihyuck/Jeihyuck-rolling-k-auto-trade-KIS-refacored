"""Same native generation, long paused protection lane, exact stale claim only."""
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from unittest.mock import patch
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_quote_runtime_bridge import IsolatedNativeQuoteRuntimeBridge
import test_tqqq_protection_hold_runtime as fixtures
import test_native_quote_runtime_bridge as source


class ExpiredProtectionQuote(source.BridgeFixture,unittest.TestCase):
    setUp=fixtures.TQQQProtectionHold.setUp
    tearDown=fixtures.TQQQProtectionHold.tearDown
    count=fixtures.TQQQProtectionHold.count
    start=fixtures.TQQQProtectionHold.start
    reopen=fixtures.TQQQProtectionHold.reopen
    init=fixtures.TQQQProtectionHold.init
    quote=fixtures.TQQQProtectionHold.quote
    reserve=fixtures.TQQQProtectionHold.reserve
    event=fixtures.TQQQProtectionHold.event
    dispatch=fixtures.TQQQProtectionHold.dispatch
    fill=fixtures.TQQQProtectionHold.fill
    _first_tp_filled=fixtures.TQQQProtectionHold._first_tp_filled

    def expired(self,gap=True,pause=timedelta(seconds=6)):
        self.init(gap=gap)
        old=self.quote("50.70")
        self.now+=pause
        return old

    def test_same_generation_expired_quote_releases_lane_after_evaluator_restart(self):
        # 12:40 → 14:43 stays in the independent full-day protection
        # window, beyond the capped AM BUY owner, same live feed generation.
        old=self.expired(pause=timedelta(minutes=123))
        self.assertEqual(123*60,(self.now-old.item.event.observed_at).total_seconds())
        self.assertFalse(self.runtime._gate.allows_buy(old.scope,infinite=True))
        self.assertTrue(self.runtime._protection_gate.allows_item(old.item))
        self.quote("53.245",claim_it=False)
        self.assertEqual("EMPTY_OR_BUSY",self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1).status)
        self.assertEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        row=self.event(old)
        self.assertEqual(("QUOTE_EXPIRED","US_TQQQ_QUOTE_EXPIRED_NOT_EVALUATED",None,None),
            (row["state"],row["no_order_reason"],row["token"],row["term"]))
        self.assertEqual(0,self.count(self.g.reservations))
        self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        # The evaluator reopens, but native socket/lease generation remains
        # running and the next already queued quote stays exact and current.
        generation=old.item.event.generation
        self.runtime=self.reopen()
        self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.runtime,capacity_per_symbol=4)
        self.assertEqual("QUOTE_EXPIRED",self.event(old)["state"])
        self.assertEqual(("DUPLICATE",),self.runtime.offer_quote(old.item.quote))
        result=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1)
        self.assertEqual("CLAIMED",result.status)
        self.assertEqual(generation,result.claim.item.event.generation)
        out=self.reserve(result.claim,"53.245",attempt="fresh-tp")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED",20),(out.status,out.qty))
        self.dispatch(out)
        self.assertEqual(1,self.count(self.g.reservations))
        self.assertEqual("EMPTY_OR_BUSY",self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1).status)

    def test_prior_native_tp1_ack_fill_then_expired_quote_and_tp2_once(self):
        old=self._first_tp_filled()
        self.now+=timedelta(seconds=6)
        self.quote("56",claim_it=False)
        self.assertEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",
                         self.reserve(old,"52.89",qty=9,snapshot="snap2").status)
        self.assertEqual("QUOTE_EXPIRED",self.event(old)["state"])
        self.runtime=self.reopen()
        self.bridge=IsolatedNativeQuoteRuntimeBridge(self.s,self.runtime,capacity_per_symbol=4)
        c=self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1).claim
        self.assertEqual(old.item.event.generation,c.item.event.generation)
        out=self.reserve(c,"56",attempt="tp2",qty=9,snapshot="snap2")
        self.assertEqual(("LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED","TP2",9),
                         (out.status,out.identity.action_instance,out.qty))
        self.dispatch(out,"snap2")
        self.assertEqual(2,self.count(self.g.reservations))
        self.assertEqual("EMPTY_OR_BUSY",self.bridge.claim_protection(Lane.INFINITE_PROTECTION,term=1).status)

    def test_unexpected_existing_linked_outcome_fences_retirement(self):
        old=self.expired()
        with self.engine.begin() as db:
            db.execute(self.runtime._sell.outcomes.insert().values(identity=old.identity,digest="f"*64,
                action_key="x"*64,attempt_id="unsettled",client_key="key",qty=1))
        self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        self.assertEqual("CLAIMED",self.event(old)["state"])
        self.assertEqual(1,self.count(self.runtime._sell.outcomes))

    def test_exact_freshness_boundary_is_still_native_evaluation(self):
        self.init();old=self.quote("50.70")
        self.now=old.item.event.source_at+timedelta(seconds=5)
        self.assertEqual("TQQQ_NATIVE_PROTECTION_HOLD_RECORDED",self.reserve(old,"50.70").status)
        self.assertEqual("NO_ORDER",self.event(old)["state"])

    def test_active_buy_window_and_future_clock_do_not_expire(self):
        old=self.expired(gap=False)
        self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        self.assertEqual("CLAIMED",self.event(old)["state"])
        self.now=old.item.event.observed_at-timedelta(seconds=1)
        self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        self.assertEqual("CLAIMED",self.event(old)["state"])

    def test_pending_receipt_or_uncertain_input_never_expires(self):
        old=self.expired()
        self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70",pending_sell=True).status)
        with self.engine.begin() as db:
            db.execute(self.g.receipts.insert().values(market="US",account=self.account,symbol="TQQQ",
                attempt_id="unsettled",digest="a"*64,body={},state="PENDING"))
        self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        self.assertEqual("CLAIMED",self.event(old)["state"]);self.assertEqual(1,self.count(self.g.receipts))
        self.assertEqual(0,self.count(self.g.reservations))

    def test_wrong_nonce_payload_writer_or_generation_preserved(self):
        old=self.expired()
        changed_quote=replace(old.item.quote,last=Decimal("50.71"))
        forged=replace(old,item=replace(old.item,quote=changed_quote))
        for claim in (replace(old,token="wrong"),forged):
            self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(claim,"50.70").status)
            self.assertEqual("CLAIMED",self.event(old)["state"])
        with self.engine.begin() as db:db.execute(self.g.writer.update().where(self.g.writer.c.market=="US").values(term=2))
        self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        with self.engine.begin() as db:db.execute(self.g.writer.update().where(self.g.writer.c.market=="US").values(term=1))
        self.assertTrue(self.s.stop())
        self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        self.assertEqual("CLAIMED",self.event(old)["state"])

    def test_native_pending_metadata_changes_under_lock_keeps_original_claim(self):
        old=self.expired();original=self.g._locked
        def locked(*args,**kw):
            result=original(*args,**kw)
            if args[1] is self.g.custody:
                self.state.metadata["pending_profit_stage"]="TP1_SUBMITTED"
            return result
        with patch.object(self.g,"_locked",side_effect=locked):
            self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        self.assertEqual("CLAIMED",self.event(old)["state"])

    def test_clock_rollback_before_commit_keeps_original_claim(self):
        old=self.expired();original=self.g._locked
        def locked(*args,**kw):
            result=original(*args,**kw)
            if args[1] is self.g.custody:
                self.now=old.item.event.observed_at+timedelta(seconds=1)
            return result
        with patch.object(self.g,"_locked",side_effect=locked):
            self.assertNotEqual("TQQQ_NATIVE_QUOTE_EXPIRED_NOT_EVALUATED",self.reserve(old,"50.70").status)
        self.assertEqual("CLAIMED",self.event(old)["state"])

if __name__=="__main__":unittest.main()
