"""Real isolated native reserve -> fake submit -> ACK -> settle -> roll."""
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from decimal import Decimal
from datetime import datetime,timedelta
import sqlalchemy as sa
from trader.compact_core_v4.buy_cash_gate import IsolatedSlotAdmission,risk_holdings_digest
from trader.compact_core_v4.us_projected_exposure import ProjectedExposure
from trader.compact_core_v4.entry_risk_refresh import EntryRiskRefreshProof,IsolatedEntryRiskRefresh
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.custody_refresh import IsolatedCustodyRefresh
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
import test_buy_cash_refresh as f
import test_buy_cancel_cash as cancel

class RiskRefreshTests(unittest.TestCase):
    setUp=f.BuyCashRefreshTest.setUp
    tearDown=f.BuyCashRefreshTest.tearDown
    count=f.BuyCashRefreshTest.count
    reserve_buy=f.BuyCashRefreshTest.reserve_buy
    arm=f.BuyCashRefreshTest.arm
    dispatch=f.BuyCashRefreshTest.dispatch
    ack=f.BuyCashRefreshTest.ack
    setup_order=f.BuyCashRefreshTest.setup_order
    obs=f.BuyCashRefreshTest.obs
    receive=f.BuyCashRefreshTest.receive
    state=f.BuyCashRefreshTest.state
    proof=f.BuyCashRefreshTest.proof
    refresh=f.BuyCashRefreshTest.refresh
    cancelproof=cancel.BuyCancelCashTest.cancelproof
    apply=cancel.BuyCancelCashTest.apply

    def holdings(self,q):
        return verify_holdings(scope=self.us,broker_rows=(BrokerHolding(self.us,"A",q,q),),
            ledger_rows=() if not q else (OwnershipWitness(self.us,"A","US_STANDARD","newA",q),),
            broker_snapshot_complete=True,ledger_scope_verified=True)

    def admission(self,letter,qty,at,exposure):
        return IsolatedSlotAdmission(self.us,letter*64,1,
            ProjectedExposure("HEALTHCARE",(("HEALTHCARE",exposure),),(("HEALTHCARE",120_000_000),),None,None,"source-"+letter),
            at,risk_holdings_digest(self.holdings(qty)))

    def ready(self,market="US"):
        self.us=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        with self.engine.begin() as c:c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(spendable_micros=500_000_000))
        self.first=self.admission("a",0,"2026-12-24T15:00:00.000000+00:00",0)
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy(market="US",_slot_admission=self.first))
        proof=BuyRiskPreIOProof(self.first,0,self.holdings(0),(("A","snap",0,0,0),("B","snap",0,0,0)),3,20_000_000,True,"fresh-final-risk",timedelta(seconds=15))
        now=datetime.fromisoformat(self.first.snapshot_at)
        fence=IsolatedBuyPreIOFence(self.buy);permit=self.arm(fence,"US",risk_proof=proof,risk_now=now);self.assertIsNotNone(permit)
        self.assertEqual("FAKE_ACK_OBSERVED",self.dispatch(fence,permit,FakeTransport(),risk_proof=proof,risk_now=now+timedelta(seconds=1)))
        return fence,permit

    def fresh(self,qty=3,filled=True):
        self.setup_order("US")
        if qty:self.inbox.drain(self.receive(self.obs(qty)))
        if filled:
            self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.refresh(self.proof(revision=1,spendable=Decimal(442))))
        else:
            from trader.compact_core_v4.buy_cash_refresh import IsolatedBuyCashRefresh
            p=self.proof(revision=int(qty>0),debit=Decimal(19*qty),fee=Decimal(int(qty>0)),spendable=Decimal(500-19*qty-int(qty>0)))
            self.assertEqual("CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY",IsolatedBuyCashRefresh(self.buy).refresh(identity=self.ident,symbol="A",attempt_id="a",proof=p,cancellation=self.cancelproof(qty)))
        h,c,_=self.state()
        self.assertEqual("CUSTODY_REFRESHED_NO_ORDER_AUTHORITY",IsolatedCustodyRefresh(self.g).refresh(scope=self.us,symbol="A",writer_term=1,
            expected_revision=h["revision"],previous_snapshot_id="snap",new_snapshot_id="custody2",broker_holding=qty,broker_orderable=qty,verified_fresh_custody=True))
        self.new=self.admission("b",qty,"2026-12-24T15:01:00.000000+00:00",qty*19_000_000)
        return EntryRiskRefreshProof(self.first.digest,self.new,1,c["snapshot_id"],c["revision"],self.holdings(qty),
            (("A","custody2",h["revision"]+1),("B","snap",0)),("a",),True,"after-terminal-account")

    def roll(self,p):
        return IsolatedEntryRiskRefresh(self.buy).refresh(p)

    def test_full_fill_fresh_snapshot_restores_slots_without_reusing_old_risk(self):
        p=self.fresh()
        self.assertEqual("SLOT_SNAPSHOT_REFRESH_REQUIRED",self.reserve_buy("b","B","US",_slot_admission=self.new,cash_snapshot_id="cash2"))
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.roll(p))
        self.assertEqual("RISK_REFRESH_ALREADY_APPLIED",self.roll(p))
        self.assertEqual("SLOT_SNAPSHOT_REFRESH_REQUIRED",self.reserve_buy("b","B","US",_slot_admission=self.first,cash_snapshot_id="cash2"))
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("b","B","US",_slot_admission=self.new,cash_snapshot_id="cash2"))
        self.assertEqual("RISK_REFRESH_ALREADY_APPLIED",self.roll(p)) # never clears new reservation
        self.assertEqual(2,self.count(self.buy.slot_claims));self.assertEqual(1,self.count(self.buy.risk_refreshes))

    def test_partial_cancel_refresh_requires_exact_terminal_and_custody(self):
        p=self.fresh(qty=1,filled=False)
        self.assertEqual("RISK_REFRESH_ATTEMPT_SET_UNPROVEN",self.roll(replace(p,settled_attempt_ids=())))
        self.assertEqual("RISK_REFRESH_UNPROVEN",self.roll(replace(p,verified_projection_after_terminal=False)))
        with self.engine.begin() as c:c.execute(self.g.cancel_proofs.delete())
        self.assertEqual("RISK_REFRESH_TERMINAL_UNPROVEN",self.roll(p))
        self.assertEqual(0,self.count(self.buy.risk_refreshes))

    def test_zero_cancel_and_concurrent_exact_roll(self):
        p=self.fresh(qty=0,filled=False)
        with ThreadPoolExecutor(max_workers=2) as pool:res=list(pool.map(lambda _:self.roll(p),range(2)))
        self.assertCountEqual(["RISK_REFRESHED_NO_ORDER_AUTHORITY","RISK_REFRESH_ALREADY_APPLIED"],res)
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("b","B","US",_slot_admission=self.new,cash_snapshot_id="cash2"))
        self.assertEqual(2,self.count(self.buy.slot_claims))

    def test_stale_or_incomplete_proof_and_journal_rollback(self):
        p=self.fresh()
        self.assertEqual("RISK_REFRESH_WRITER_OR_CASH_STALE",self.roll(replace(p,cash_revision=p.cash_revision-1)))
        self.assertEqual("RISK_REFRESH_CUSTODY_STALE",self.roll(replace(p,custody_revisions=(("B","snap",0),))))
        self.assertEqual("RISK_REFRESH_SNAPSHOT_TIME_STALE",self.roll(replace(p,admission=replace(p.admission,snapshot_at=self.first.snapshot_at))))
        self.assertEqual("RISK_REFRESH_HOLDING_PROOF_MISMATCH",self.roll(replace(p,holdings=self.holdings(2))))
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail(c,cursor,s,parameters,context,executemany):
            if s.startswith("UPDATE cc_v4_iso_entry_slot_budget"):raise RuntimeError("fixture risk update failed")
        try:
            with self.assertRaises(RuntimeError):self.roll(p)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(0,self.count(self.buy.risk_refreshes))
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.roll(p))
        self.engine.dispose()
        self.assertEqual("RISK_REFRESH_ALREADY_APPLIED",self.roll(p))

    def test_partial_cancel_exact_roll_and_new_projected_exposure_charged(self):
        p=self.fresh(qty=1,filled=False)
        self.assertEqual("RISK_REFRESHED_NO_ORDER_AUTHORITY",self.roll(p))
        # $19 existing holding plus $120 requested exceeds the same $120 cap.
        self.assertEqual("projected_cluster_cap_exceeded",self.reserve_buy("b","B","US",qty=6,_slot_admission=self.new,cash_snapshot_id="cash2"))
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("b","B","US",qty=5,_slot_admission=self.new,cash_snapshot_id="cash2"))

    def test_pending_buy_does_not_roll_with_fresh_looking_witness(self):
        self.setup_order("US")
        new=self.admission("b",0,"2026-12-24T15:01:00.000000+00:00",0)
        p=EntryRiskRefreshProof(self.first.digest,new,1,"cash",0,self.holdings(0),
            (("A","snap",0),("B","snap",0)),("a",),True,"after-terminal-account")
        self.assertEqual("RISK_REFRESH_OUTSTANDING_RESERVATION",self.roll(p))
        self.assertEqual(0,self.count(self.buy.risk_refreshes))
