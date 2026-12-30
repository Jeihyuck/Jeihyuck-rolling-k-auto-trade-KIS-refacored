"""Existing KR balance-worker entrypoint automatically activates exact new PB1 holdings."""
from dataclasses import replace
from datetime import timedelta
import unittest
import sqlalchemy as sa

from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.reservation_gateway import IsolatedReservationGateway
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
import test_kr_new_holding_admission as native_fixture
from test_kr_new_holding_admission import quote

class AutomaticKRBuyProtection(unittest.TestCase):
    setUp=native_fixture.KRBuyProtectionBridge.setUp
    tearDown=native_fixture.KRBuyProtectionBridge.tearDown
    count=native_fixture.KRBuyProtectionBridge.count
    make=native_fixture.KRBuyProtectionBridge.make
    make_ws=native_fixture.KRBuyProtectionBridge.make_ws
    ws_trade=native_fixture.KRBuyProtectionBridge.ws_trade
    setup_native_buy=native_fixture.KRBuyProtectionBridge.setup_native_buy
    init=native_fixture.KRBuyProtectionBridge.init
    connect=native_fixture.KRBuyProtectionBridge.connect
    receipt=native_fixture.KRBuyProtectionBridge.receipt
    cash_refresh=native_fixture.KRBuyProtectionBridge.cash_refresh
    balance=native_fixture.KRBuyProtectionBridge.balance
    exercise_admitted_sell_close=native_fixture.KRBuyProtectionBridge.exercise_admitted_sell_close

    def refresh(self,**changes):
        return self.rt.refresh_pb1_balance_source(**(dict(read_balance=self.balance)|changes))

    def reopen(self):
        self.engine.dispose();self.g=IsolatedReservationGateway(self.engine)
        self.buy=IsolatedBuyCashGate(self.g);self.rt=self.connect()

    def empty_pb1_roster(self):
        with self.engine.begin() as db:
            k=self.rt._inbox.key(self.scope,Lane.PB1_PROTECTION)
            db.execute(self.rt._inbox.symbols.delete().where(self.rt._inbox.symbols.c.lane_key==k))
            db.execute(self.rt._inbox.lanes.delete().where(self.rt._inbox.lanes.c.key==k))
        self.prep=replace(self.prep,pb1_holdings=frozenset());self.rt=self.connect()

    def test_existing_worker_buy_to_protection_after_terminal_cash_and_restart(self):
        self.init()
        # Partial native BUY does not become a newly routable protection
        # holding; existing distinct ordinary custody still refreshes.
        self.receipt()
        partial=self.refresh()
        self.assertEqual((("005930","KR_NEW_HOLDING_BUY_NOT_TERMINAL"),),partial.new_holding_admissions)
        self.assertEqual({"086280"},set(dict(partial.snapshots)))
        self.assertEqual(1,self.calls)
        self.assertEqual((),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        _,book=self.receipt(True)
        pre_cash=self.refresh()
        self.assertEqual((("005930","KR_NEW_HOLDING_BUY_NOT_TERMINAL"),),pre_cash.new_holding_admissions)
        self.assertEqual(2,self.calls)
        self.cash_refresh(book)
        # No call to the explicit #800 admission API. One original account
        # read covers both the old manual holding and the exact new one.
        fresh=self.refresh()
        self.assertEqual("BALANCE_SOURCE_VERIFIED",fresh.source_status)
        self.assertEqual((("005930","KR_NEW_HOLDING_PROTECTION_ADMITTED"),),fresh.new_holding_admissions)
        self.assertEqual({"005930","086280"},set(dict(fresh.snapshots)))
        self.assertEqual(3,self.calls)
        self.assertEqual(self.prep.entry_candidates,self.rt._workset.entry_candidates)
        self.assertEqual(self.prep.observation_candidates,self.rt._workset.observation_candidates)
        self.assertEqual(frozenset({"005930","086280"}),self.rt._workset.pb1_holdings)
        self.assertEqual(frozenset({"122630"}),self.rt._workset.infinite_holdings)
        again=self.refresh()
        self.assertEqual((),again.new_holding_admissions)
        self.assertEqual(4,self.calls)
        self.reopen()
        self.assertEqual((),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        reopened=self.refresh()
        self.assertEqual((("005930","KR_NEW_HOLDING_PROTECTION_ADMITTED"),),reopened.new_holding_admissions)
        self.assertEqual(5,self.calls)
        # Reuse the exact real #800 isolated native protective policy, one
        # fake SELL, original partial/final receipt, and Close comparison.
        self.exercise_admitted_sell_close()

    def test_first_holding_needs_cap_and_circuit_deferral_no_extra_read(self):
        self.init();self.empty_pb1_roster()
        self.receipt()
        self.assertEqual((("005930","KR_NEW_HOLDING_BUY_NOT_TERMINAL"),),self.refresh().new_holding_admissions)
        _,book=self.receipt(True);self.cash_refresh(book)
        denied=self.refresh()
        self.assertEqual("BALANCE_NO_ORDINARY_HOLDINGS",denied.source_status)
        self.assertEqual((("005930","KR_NEW_HOLDING_LANE_CAPACITY_UNPROVEN"),),denied.new_holding_admissions)
        self.assertEqual(0,self.calls)
        def failed(s):self.calls+=1;return None
        start=self.now
        failed_result=self.refresh(read_balance=failed,new_holding_capacity_per_symbol=4)
        self.assertEqual("BALANCE_SOURCE_UNVERIFIED",failed_result.source_status)
        self.assertEqual(1,self.calls)
        self.assertFalse(self.rt._workset.pb1_holdings)
        self.reopen()
        statements=[]
        def capture(c,cursor,stmt,p,ctx,m):statements.append(stmt.strip().upper())
        sa.event.listen(self.engine,"before_cursor_execute",capture)
        try:
            for i in range(1,5):
                self.now=start+timedelta(seconds=i)
                deferred=self.refresh(new_holding_capacity_per_symbol=4)
                self.assertEqual("BALANCE_RETRY_DEFERRED",deferred.source_status)
                self.assertEqual((),deferred.new_holding_admissions)
        finally:sa.event.remove(self.engine,"before_cursor_execute",capture)
        self.assertEqual(4,len(statements))
        self.assertTrue(all(s.startswith("SELECT") and "ROW_NUMBER" not in s for s in statements))
        self.assertEqual(1,self.calls)
        self.now=start+timedelta(seconds=5)
        success=self.refresh(new_holding_capacity_per_symbol=4)
        self.assertEqual((("005930","KR_NEW_HOLDING_PROTECTION_ADMITTED"),),success.new_holding_admissions)
        self.assertEqual(2,self.calls)
        self.assertEqual(frozenset({"005930"}),self.rt._workset.pb1_holdings)
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"122630",self.now,20,1)))
        self.assertEqual("KR_INFINITE_OWNER_ROUTE_REQUIRED",self.rt.claim_next(Lane.INFINITE_PROTECTION,term=1).status)

    def test_ambiguous_candidate_cannot_starve_valid_and_revision_race_denies(self):
        self.init(both_eligible=True);self.receipt();_,book=self.receipt(True);self.cash_refresh(book)
        # Synthetic ambiguity fault injection (no actual order or fill).
        # Both corrupt rows belong to a distinct frozen eligible candidate,
        # and must not starve the independently exact 005930 terminal proof.
        r=self.buy.reserved
        with self.engine.begin() as db:
            orig=dict(db.execute(sa.select(r).where(r.c.attempt_id=="a")).mappings().one())
            for i in range(2):
                db.execute(r.insert().values(**(orig|dict(symbol="000660",attempt_id=f"ambiguous-{i}",client_key=f"ambiguous-{i}"))))
        def raced(s):
            result=self.balance(s)
            # The original-balance worker captured the revision before GET.
            # A concurrent local economic/reconciliation revision invalidates
            # only this new symbol's stale observation, never the manual row.
            with self.engine.begin() as db:
                db.execute(self.g.custody.update().where(self.g.custody.c.symbol=="005930").values(
                    revision=self.g.custody.c.revision+1))
            return result
        denied=self.refresh(read_balance=raced)
        self.assertEqual((("000660","KR_NEW_HOLDING_AMBIGUOUS_TERMINAL_EVIDENCE"),
                          ("005930","KR_NEW_HOLDING_STALE_REFRESH_REVISION")),denied.new_holding_admissions)
        self.assertEqual({"086280"},set(dict(denied.snapshots)))
        self.assertEqual((),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        success=self.refresh()
        self.assertEqual((("000660","KR_NEW_HOLDING_AMBIGUOUS_TERMINAL_EVIDENCE"),
                          ("005930","KR_NEW_HOLDING_PROTECTION_ADMITTED")),success.new_holding_admissions)
        self.assertEqual({"005930","086280"},set(dict(success.snapshots)))
        self.assertEqual(("QUEUED",),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        self.assertEqual((),self.rt.offer_quote(quote(self.scope,"000660",self.now,20,1)))
        self.assertEqual(2,self.calls)
        self.assertEqual(0,self.count(self.g.reservations))

    def test_new_same_symbol_peer_during_account_get_denies_locked_admission(self):
        self.init();self.receipt();_,book=self.receipt(True);self.cash_refresh(book)
        r=self.buy.reserved
        def concurrent_peer(s):
            balance=self.balance(s)
            with self.engine.begin() as db:
                orig=dict(db.execute(sa.select(r).where(r.c.attempt_id=="a")).mappings().one())
                # Synthetic competing terminal reservation appears after
                # discovery but before the new roster's writer-lock commit.
                db.execute(r.insert().values(**(orig|dict(attempt_id="late-ambiguous",client_key="late-ambiguous"))))
            return balance
        denied=self.refresh(read_balance=concurrent_peer)
        self.assertEqual((("005930","KR_NEW_HOLDING_AMBIGUOUS_TERMINAL_EVIDENCE"),),denied.new_holding_admissions)
        self.assertEqual(frozenset({"086280"}),self.rt._workset.pb1_holdings)
        self.assertEqual((),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        with self.engine.begin() as db:db.execute(r.delete().where(r.c.attempt_id=="late-ambiguous"))
        self.assertEqual((("005930","KR_NEW_HOLDING_PROTECTION_ADMITTED"),),self.refresh().new_holding_admissions)
        self.assertEqual(2,self.calls)

    def test_unverified_missing_and_competing_owner_never_expand(self):
        self.init();self.receipt();_,book=self.receipt(True);self.cash_refresh(book)
        incomplete=self.refresh(read_balance=lambda s:self.balance(s,complete=False))
        self.assertEqual((("005930","KR_NEW_HOLDING_BALANCE_SOURCE_UNVERIFIED"),),incomplete.new_holding_admissions)
        self.now+=timedelta(seconds=5)
        missing=self.refresh(read_balance=lambda s:self.balance(s,missing=True))
        self.assertEqual((("005930","KR_NEW_HOLDING_BALANCE_SYMBOL_MISSING"),),missing.new_holding_admissions)
        self.assertEqual({"086280"},set(dict(missing.snapshots)))
        with self.engine.begin() as db:
            db.execute(self.g.binding.insert().values(market="KR",account=self.account,epoch=self.scope.epoch,
                owner="PB1",lifecycle="competing",symbol="005930"))
        conflict=self.refresh()
        self.assertEqual((("005930","KR_NEW_HOLDING_BALANCE_OWNER_UNPROVEN"),),conflict.new_holding_admissions)
        self.assertEqual({"086280"},set(dict(conflict.snapshots)))
        self.assertEqual(frozenset({"086280"}),self.rt._workset.pb1_holdings)
        self.assertEqual((),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        self.assertEqual(0,self.count(self.g.reservations))

    def test_missing_or_invalid_terminal_native_receipt_and_candidate_bound(self):
        self.init();self.receipt();digest,book=self.receipt(True);self.cash_refresh(book)
        rr=self.g.receipts
        with self.engine.begin() as db:
            saved=dict(db.execute(sa.select(rr).where(rr.c.digest==digest)).mappings().one())
            db.execute(rr.delete().where(rr.c.digest==digest))
        result=self.refresh()
        self.assertEqual((("005930","KR_NEW_HOLDING_NATIVE_RECEIPT_MISSING"),),result.new_holding_admissions)
        self.assertEqual({"086280"},set(dict(result.snapshots)))
        proof=saved["native_kr_book_proof"]
        with self.engine.begin() as db:
            db.execute(rr.insert().values(**(saved|dict(native_kr_book_proof=dict(proof,digest="bad")))))
        result=self.refresh()
        self.assertEqual((("005930","KR_NEW_HOLDING_EVIDENCE_UNPROVEN"),),result.new_holding_admissions)
        self.assertEqual((),self.rt.offer_quote(quote(self.scope,"005930",self.now,20,1)))
        # Over-bound synthetic PREP cannot be used to expand the ordinary
        # roster; the original holding still receives its normal read.
        too_many=frozenset(f"8{i:05d}" for i in range(11))
        self.rt._workset=replace(self.rt._workset,entry_candidates=too_many,observation_candidates=too_many)
        self.assertEqual((("*","KR_NEW_HOLDING_CANDIDATE_BOUND_UNPROVEN"),),self.refresh().new_holding_admissions)
        self.assertEqual(frozenset({"086280"}),self.rt._workset.pb1_holdings)
        self.assertEqual(3,self.calls)
