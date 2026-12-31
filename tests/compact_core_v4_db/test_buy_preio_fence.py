from concurrent.futures import ThreadPoolExecutor
import unittest
import sqlalchemy as sa
from trader.compact_core_v4.buy_preio_fence import IsolatedBuyPreIOFence
from trader.compact_core_v4.preio_fence import FakeTransport
from trader.compact_core_v4.decision_events import Scope
from trader.execution_state import SemanticActionIdentity
import test_buy_cash_gate as fixture


class BuyPreIOFenceTest(unittest.TestCase):
    setUp=fixture.BuyCashGateTest.setUp
    tearDown=fixture.BuyCashGateTest.tearDown
    reserve_buy=fixture.BuyCashGateTest.reserve_buy
    count=fixture.BuyCashGateTest.count
    def arm(self,fence,market="KR",**changes):
        s=Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
        ident=SemanticActionIdentity("practice",self.account,market,s.epoch,"PB1" if market=="KR" else "US_STANDARD","newA","BUY_ENTRY:ENTRY" if market=="KR" else "ENTRY",s.trading_date)
        return fence.arm(**(dict(scope=s,identity=ident,symbol="A",attempt_id="a",writer_term=1,custody_snapshot_id="snap",cash_snapshot_id="cash",verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)|changes))
    def dispatch(self,fence,p,transport,**changes):
        return fence.dispatch_fake(p,transport,**(dict(verified_fresh_quote=True,verified_entry_authorized=True,verified_fresh_cash=True)|changes))
    def ready(self,market="KR"):
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy(market=market))
        f=IsolatedBuyPreIOFence(self.buy);p=self.arm(f,market);self.assertIsNotNone(p)
        return f,p
    def test_us_concurrent_permit_one_fake_request_and_no_rearm(self):
        f,p=self.ready("US");t=FakeTransport()
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=list(pool.map(lambda _:self.dispatch(f,p,t),range(2)))
        self.assertCountEqual(["FAKE_ACK_OBSERVED","PERMIT_INVALID_OR_SPENT"],results)
        self.assertEqual(["a"],t.requests)
        self.assertIsNone(self.arm(IsolatedBuyPreIOFence(self.buy),"US"))
    def test_kr_lost_ack_and_restart_preserve_reserved_cash(self):
        f,p=self.ready();t=FakeTransport("lost_ack")
        self.assertEqual("FAKE_ACK_LOST",self.dispatch(f,p,t))
        self.assertEqual(["a"],t.requests)
        self.engine.dispose();other=IsolatedBuyPreIOFence(self.buy)
        self.assertIsNone(self.arm(other))
        self.assertEqual("PERMIT_INVALID_OR_SPENT",self.dispatch(other,p,t))
        self.assertEqual("INSUFFICIENT_UNRESERVED_CASH",self.reserve_buy("b","B"))
    def test_crash_after_fake_send_preserves_possible_send(self):
        f,p=self.ready();t=FakeTransport("after_send")
        with self.assertRaises(RuntimeError):self.dispatch(f,p,t)
        self.assertEqual(["a"],t.requests)
        with self.engine.connect() as c:self.assertEqual("POSSIBLE_SEND",c.execute(sa.select(self.g.dispatch_journal.c.status)).scalar_one())
        self.assertIsNone(self.arm(IsolatedBuyPreIOFence(self.buy)))
    def test_changed_cash_snapshot_fences_transport(self):
        f,p=self.ready();t=FakeTransport()
        with self.engine.begin() as c:c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="KR").values(snapshot_id="changed"))
        self.assertEqual("FINAL_PREIO_FENCED",self.dispatch(f,p,t));self.assertEqual([],t.requests)
        self.assertIsNone(self.arm(f,cash_snapshot_id="changed"))
    def test_fresh_cash_insufficient_after_arm_fences_even_same_snapshot(self):
        f,p=self.ready();t=FakeTransport()
        with self.engine.begin() as c:c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="KR").values(spendable_micros=60_000_000))
        self.assertEqual("FINAL_PREIO_FENCED",self.dispatch(f,p,t));self.assertEqual([],t.requests)
    def test_writer_change_after_reservation_prevents_old_or_new_arm(self):
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy())
        f=IsolatedBuyPreIOFence(self.buy)
        with self.engine.begin() as c:c.execute(self.g.writer.update().where(self.g.writer.c.market=="KR").values(term=2))
        self.assertIsNone(self.arm(f));self.assertIsNone(self.arm(f,writer_term=2))
    def test_final_risk_policy_cannot_be_bypassed(self):
        f,p=self.ready();t=FakeTransport()
        self.assertEqual("FINAL_BUY_PROOF_UNPROVEN",self.dispatch(f,p,t,verified_entry_authorized=False))
        self.assertEqual([],t.requests);self.assertIsNone(self.arm(f))
    def test_changed_native_requested_quantity_fences_transport(self):
        f,p=self.ready();t=FakeTransport()
        with self.engine.begin() as c:c.execute(self.g.attempts.update().where(self.g.attempts.c.attempt_id=="a").values(requested_qty=4))
        self.assertEqual("FINAL_PREIO_FENCED",self.dispatch(f,p,t));self.assertEqual([],t.requests)
