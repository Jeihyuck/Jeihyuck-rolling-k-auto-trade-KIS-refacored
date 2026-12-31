import unittest
from datetime import datetime,timedelta
from dataclasses import replace
import sqlalchemy as sa
from trader.compact_core_v4.buy_risk_preio import BuyRiskPreIOProof
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.buy_cash_gate import IsolatedSlotAdmission,risk_holdings_digest
from trader.compact_core_v4.us_projected_exposure import ProjectedExposure
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.holding_ownership import verify_holdings
import test_buy_preio_fence as f

class RiskPreIOTests(unittest.TestCase):
    setUp=f.BuyPreIOFenceTest.setUp
    tearDown=f.BuyPreIOFenceTest.tearDown
    count=f.BuyPreIOFenceTest.count
    reserve_buy=f.BuyPreIOFenceTest.reserve_buy
    arm=f.BuyPreIOFenceTest.arm
    dispatch=f.BuyPreIOFenceTest.dispatch

    def make(self):
        scope=Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch)
        holdings=verify_holdings(scope=scope,broker_rows=(),ledger_rows=(),broker_snapshot_complete=True,ledger_scope_verified=True)
        at="2026-12-24T15:00:00.000000+00:00"
        admission=IsolatedSlotAdmission(scope,"a"*64,2,ProjectedExposure("HEALTHCARE",(),(),100_000_000,None,"exposure"),
            at,risk_holdings_digest(holdings))
        self.now=datetime.fromisoformat(at)
        self.proof=BuyRiskPreIOProof(admission,0,holdings,(("A","snap",0,0,0),("B","snap",0,0,0)),3,20_000_000,True,"final-source",timedelta(seconds=15))
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy(market="US",_slot_admission=admission))
        self.fence=IsolatedBuyPreIOFence(self.buy)

    def armed(self,proof=None):
        return self.arm(self.fence,"US",risk_proof=proof or self.proof,risk_now=self.now)

    def send(self,p,t,**changes):
        kw=dict(risk_proof=self.proof,risk_now=self.now+timedelta(seconds=1))|changes
        return self.dispatch(self.fence,p,t,**kw)

    def test_risk_managed_order_requires_exact_proof_before_arm(self):
        self.make()
        self.assertIsNone(self.arm(self.fence,"US"))
        for proof in (replace(self.proof,verified_final_risk=False),replace(self.proof,qty=2),
                replace(self.proof,price_micros=19_000_000),replace(self.proof,cash_revision=1),
                replace(self.proof,custody_rows=(("A","snap",0,0,0),)),
                replace(self.proof,admission=replace(self.proof.admission,digest="b"*64)),
                replace(self.proof,admission=replace(self.proof.admission,exposure=replace(self.proof.admission.exposure,default_cap=200_000_000)))):
            self.assertIsNone(self.armed(proof))
        self.assertEqual(0,self.count(self.g.dispatch_journal))
        p=self.armed();self.assertIsNotNone(p);t=FakeTransport()
        self.assertEqual("FAKE_ACK_OBSERVED",self.send(p,t))
        self.assertEqual(["a"],t.requests);self.assertEqual("PERMIT_INVALID_OR_SPENT",self.send(p,t))

    def test_other_symbol_custody_change_fences_even_target_unchanged(self):
        self.make();p=self.armed();self.assertIsNotNone(p)
        with self.engine.begin() as c:c.execute(self.g.custody.update().where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="B").values(revision=1,snapshot_id="new"))
        t=FakeTransport();self.assertEqual("FINAL_PREIO_FENCED",self.send(p,t));self.assertEqual([],t.requests)
        self.assertIsNone(self.armed())

    def test_cash_revision_change_with_same_snapshot_fences(self):
        self.make();p=self.armed();self.assertIsNotNone(p)
        with self.engine.begin() as c:c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(revision=1))
        t=FakeTransport();self.assertEqual("FINAL_PREIO_FENCED",self.send(p,t));self.assertEqual([],t.requests)

    def test_expired_proof_does_not_rearm(self):
        self.make();p=self.armed();self.assertIsNotNone(p)
        t=FakeTransport();self.assertEqual("FINAL_PREIO_FENCED",self.send(p,t,risk_now=self.now+timedelta(seconds=16)))
        self.assertEqual([],t.requests);self.assertIsNone(self.armed())

    def test_changed_or_missing_final_proof_never_sends(self):
        self.make();p=self.armed();self.assertIsNotNone(p)
        t=FakeTransport();self.assertEqual("FINAL_BUY_RISK_PROOF_UNPROVEN",self.send(p,t,risk_proof=None))
        self.assertEqual([],t.requests);self.assertIsNone(self.armed())

    def test_new_account_pending_receipt_fences(self):
        self.make();p=self.armed();self.assertIsNotNone(p)
        with self.engine.begin() as c:c.execute(self.g.receipts.insert().values(digest="other",market="US",account=self.account,symbol="B",attempt_id="other",body={},state="PENDING"))
        t=FakeTransport();self.assertEqual("FINAL_PREIO_FENCED",self.send(p,t));self.assertEqual([],t.requests)

    def test_tampered_slot_claim_fences(self):
        self.make();p=self.armed();self.assertIsNotNone(p)
        with self.engine.begin() as c:c.execute(self.buy.slot_claims.update().where(self.buy.slot_claims.c.attempt_id=="a").values(notional_micros=59_000_000))
        t=FakeTransport();self.assertEqual("FINAL_PREIO_FENCED",self.send(p,t));self.assertEqual([],t.requests)

    def test_orphan_other_active_buy_charge_fences(self):
        self.make()
        with self.engine.begin() as c:c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(spendable_micros=500_000_000))
        # Add one smaller order inside both caps before arming the first.
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("b","B","US",qty=1,_slot_admission=self.proof.admission))
        p=self.armed();self.assertIsNotNone(p)
        with self.engine.begin() as c:c.execute(self.buy.slot_claims.delete().where(self.buy.slot_claims.c.attempt_id=="b"))
        t=FakeTransport();self.assertEqual("FINAL_PREIO_FENCED",self.send(p,t));self.assertEqual([],t.requests)
