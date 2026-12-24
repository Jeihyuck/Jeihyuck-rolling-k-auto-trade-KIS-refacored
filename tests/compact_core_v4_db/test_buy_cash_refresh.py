import unittest
from dataclasses import replace
from decimal import Decimal
from concurrent.futures import ThreadPoolExecutor
import sqlalchemy as sa
from trader.compact_core_v4.buy_cash_refresh import IsolatedBuyCashRefresh,TerminalBuyCashProof
from trader.settlement.schema import applications
import test_buy_settlement_inbox as f


class BuyCashRefreshTest(unittest.TestCase):
    setUp=f.BuySettlementInboxTest.setUp
    tearDown=f.BuySettlementInboxTest.tearDown
    count=f.BuySettlementInboxTest.count
    reserve_buy=f.BuySettlementInboxTest.reserve_buy
    arm=f.BuySettlementInboxTest.arm
    dispatch=f.BuySettlementInboxTest.dispatch
    ready=f.BuySettlementInboxTest.ready
    ack=f.BuySettlementInboxTest.ack
    setup_order=f.BuySettlementInboxTest.setup_order
    obs=f.BuySettlementInboxTest.obs
    receive=f.BuySettlementInboxTest.receive
    state=f.BuySettlementInboxTest.state
    def full(self,market="KR"):
        self.setup_order(market)
        self.inbox.drain(self.receive(self.obs(1)))
        self.inbox.drain(self.receive(self.obs(3)))
    def proof(self,**changes):
        return replace(TerminalBuyCashProof("cash","cash2",2,1,"original","KRX" if self.market=="KR" else "NASD","KRW" if self.market=="KR" else "USD",Decimal(57),Decimal(1),Decimal(42),"fresh-account-witness",True,True),**changes)
    def refresh(self,proof=None):
        return IsolatedBuyCashRefresh(self.buy).refresh(identity=self.ident,symbol="A",attempt_id="a",proof=proof or self.proof())
    def test_full_kr_release_and_new_cash_limit_exact(self):
        self.full()
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.refresh())
        h,c,r=self.state()
        self.assertTrue(h["uncertain"])
        self.assertEqual((42_000_000,3,False,True),(c["spendable_micros"],c["revision"],c["uncertain"],r["terminal"]))
        self.assertEqual("INSUFFICIENT_UNRESERVED_CASH",self.reserve_buy("b","B",cash_snapshot_id="cash2"))
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("b","B",cash_snapshot_id="cash2",qty=2))
    def test_partial_cannot_release_and_pending_receipt_blocks(self):
        self.setup_order();self.inbox.drain(self.receive(self.obs(1)))
        self.assertEqual("CASH_REFRESH_FULL_FILL_OR_DEBIT_UNPROVEN",self.refresh(self.proof(revision=1,debit=Decimal(19))))
        self.inbox.drain(self.receive(self.obs(3)))
        self.receive(self.obs(3,evidence_digest="new"))
        self.assertEqual("CASH_REFRESH_PENDING_ACCOUNT_RECEIPT",self.refresh())
        self.assertFalse(self.state()[2]["terminal"])
    def test_us_wrong_proof_stale_revision_fee_and_unknown_custody(self):
        self.full("US")
        for p in (self.proof(authoritative=False),self.proof(spendable_after_debit_before_local_reserves=False),self.proof(revision=1),self.proof(writer_term=2),self.proof(fee=Decimal("1.01")),self.proof(broker_order_no="wrong")):
            self.assertFalse(self.refresh(p).startswith("CASH_REFRESHED"))
        with self.engine.begin() as c:c.execute(self.g.custody.update().where(self.g.custody.c.market=="US",self.g.custody.c.symbol=="B").values(uncertain=True,uncertain_reason="ACK_IDENTITY_CONFLICT"))
        self.assertEqual("CASH_REFRESH_UNRESOLVED_CUSTODY",self.refresh())
        self.assertFalse(self.state()[2]["terminal"])
    def test_concurrent_exact_replay_and_conflict(self):
        self.full("US")
        with ThreadPoolExecutor(max_workers=2) as pool:res=list(pool.map(lambda _:self.refresh(),range(2)))
        self.assertCountEqual(["CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY","CASH_REFRESH_ALREADY_APPLIED"],res)
        self.assertEqual(1,self.count(self.buy.cash_refreshes))
        self.assertEqual("CASH_REFRESH_TERMINAL_CONFLICT",self.refresh(self.proof(spendable=Decimal(100))))
        self.assertEqual(42_000_000,self.state()[1]["spendable_micros"])
    def test_native_ledger_and_atomic_rollback(self):
        self.full()
        with self.engine.begin() as c:c.execute(applications.update().values(priced_qty=2))
        self.assertEqual("CASH_REFRESH_LEDGER_UNPROVEN",self.refresh())
        with self.engine.begin() as c:c.execute(applications.update().values(priced_qty=3))
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail(c,cursor,s,parameters,context,executemany):
            if s.startswith("UPDATE cc_v4_iso_buy_cash SET") and "snapshot_id=" in s:raise RuntimeError("fixture cash write failure")
        try:
            with self.assertRaises(RuntimeError):self.refresh()
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(0,self.count(self.buy.cash_refreshes));self.assertFalse(self.state()[2]["terminal"])
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.refresh())
    def test_unrelated_outstanding_reservation_stays_charged(self):
        self.setup_order()
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("b","B",qty=1))
        self.inbox.drain(self.receive(self.obs(3)))
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.refresh(self.proof(revision=1)))
        with self.engine.connect() as c:
            r=c.execute(sa.select(self.buy.reserved).where(self.buy.reserved.c.attempt_id=="b")).mappings().one()
        self.assertFalse(r["terminal"]);self.assertEqual(21_000_000,r["reserved_micros"])
    def test_snapshot_identity_cannot_recycle_earlier_balance(self):
        self.full()
        with self.engine.begin() as c:
            c.execute(self.buy.cash_refreshes.insert().values(attempt_id="earlier",market="KR",account=self.account,snapshot_id="cash",previous_snapshot_id="older",proof_digest="earlier-proof"))
        self.assertEqual("CASH_REFRESH_SNAPSHOT_REUSED",self.refresh(self.proof(snapshot_id="older")))
        self.assertFalse(self.state()[2]["terminal"])
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.refresh())
