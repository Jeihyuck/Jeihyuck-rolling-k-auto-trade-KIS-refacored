import unittest
from decimal import Decimal
from dataclasses import replace
from concurrent.futures import ThreadPoolExecutor
import sqlalchemy as sa
from trader.compact_core_v4.buy_cash_refresh import IsolatedBuyCashRefresh
from trader.compact_core_v4.cancel_recovery import TerminalCancellationEvidence
from trader.settlement.schema import applications
import test_buy_cash_refresh as f


class BuyCancelCashTest(unittest.TestCase):
    setUp=f.BuyCashRefreshTest.setUp
    tearDown=f.BuyCashRefreshTest.tearDown
    count=f.BuyCashRefreshTest.count
    reserve_buy=f.BuyCashRefreshTest.reserve_buy
    arm=f.BuyCashRefreshTest.arm
    dispatch=f.BuyCashRefreshTest.dispatch
    ready=f.BuyCashRefreshTest.ready
    ack=f.BuyCashRefreshTest.ack
    setup_order=f.BuyCashRefreshTest.setup_order
    obs=f.BuyCashRefreshTest.obs
    receive=f.BuyCashRefreshTest.receive
    state=f.BuyCashRefreshTest.state
    proof=f.BuyCashRefreshTest.proof
    def cancelproof(self,filled,**changes):
        return replace(TerminalCancellationEvidence("original","cancel-original","key-a",self.ident.trade_date,"KRX" if self.market=="KR" else "NASD",3,filled,3-filled,0,"cancel-proof",True),**changes)
    def apply(self,filled,*,p=None,cancel=None):
        p=p or self.proof(revision=int(filled>0),debit=Decimal(19*filled),fee=Decimal(int(filled>0)),spendable=Decimal(100-19*filled-int(filled>0)))
        return IsolatedBuyCashRefresh(self.buy).refresh(identity=self.ident,symbol="A",attempt_id="a",proof=p,cancellation=cancel or self.cancelproof(filled))
    def test_zero_cancel_releases_cash_no_quantity_or_new_order(self):
        self.setup_order()
        self.assertEqual("CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY",self.apply(0))
        h,c,r=self.state();self.assertEqual((0,0,True,100_000_000),(h["holding"],h["orderable"],r["terminal"],c["spendable_micros"]))
        self.assertTrue(h["uncertain"]);self.assertEqual("CASH_REFRESH_ALREADY_APPLIED",self.apply(0))
        self.assertEqual(1,self.count(self.g.cancel_proofs))
    def test_partial_us_cancel_exact_debit_and_concurrent_replay(self):
        self.setup_order("US");self.inbox.drain(self.receive(self.obs(1)))
        with ThreadPoolExecutor(max_workers=2) as pool:result=list(pool.map(lambda _:self.apply(1),range(2)))
        self.assertCountEqual(["CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY","CASH_REFRESH_ALREADY_APPLIED"],result)
        h,c,r=self.state();self.assertEqual((1,0,80_000_000,True),(h["holding"],h["orderable"],c["spendable_micros"],r["terminal"]))
        with self.engine.connect() as conn:self.assertEqual("CANCELLED_PARTIAL_FILL",conn.execute(sa.select(self.g.attempts.c.attempt_state)).scalar_one())
    def test_unvalidated_cancel_and_pending_actual_fill_block(self):
        self.setup_order()
        for p in (self.cancelproof(0,open_qty=1),self.cancelproof(0,broker_order_no="wrong"),self.cancelproof(1),self.cancelproof(0,authoritative=False)):
            self.assertNotEqual("CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY",self.apply(0,cancel=p))
        self.receive(self.obs(1));self.assertEqual("CASH_REFRESH_PENDING_ACCOUNT_RECEIPT",self.apply(0))
        self.assertFalse(self.state()[2]["terminal"]);self.assertEqual(0,self.count(self.g.cancel_proofs))
    def test_ledger_quantity_required_and_cancel_cash_rollback(self):
        self.setup_order();self.inbox.drain(self.receive(self.obs(1)))
        with self.engine.begin() as c:c.execute(applications.update().values(priced_qty=0))
        self.assertEqual("CASH_REFRESH_LEDGER_UNPROVEN",self.apply(1))
        with self.engine.begin() as c:c.execute(applications.update().values(priced_qty=1))
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail(c,cursor,s,parameters,context,executemany):
            if s.startswith("UPDATE cc_v4_iso_buy_cash_reservation"):raise RuntimeError("terminal write failed")
        try:
            with self.assertRaises(RuntimeError):self.apply(1)
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail)
        self.assertEqual(0,self.count(self.g.cancel_proofs));self.assertFalse(self.state()[2]["terminal"])
        self.assertEqual("CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY",self.apply(1))
    def test_cancel_identity_conflict_with_prior_sell_fences_account(self):
        self.setup_order()
        with self.engine.begin() as c:
            c.execute(self.g.ack_bindings.insert().values(attempt_id="sell-prior",market="KR",account=self.account,symbol="B",side="SELL",trade_date=self.ident.trade_date,exchange="KRX",broker_order_no="sell-original",client_key="sell-key",proof_digest="sell-ack"))
            c.execute(self.g.cancel_proofs.insert().values(attempt_id="sell-prior",market="KR",account=self.account,trade_date=self.ident.trade_date,exchange="KRX",cancel_order_no="cancel-original",proof_digest="sell-cancel",filled=0,cancelled=1))
        self.assertEqual("CASH_REFRESH_CANCEL_IDENTITY_CONFLICT",self.apply(0))
        self.assertFalse(self.state()[2]["terminal"]);self.assertTrue(self.state()[1]["uncertain"])
        with self.engine.connect() as c:
            self.assertEqual({"A":"CANCEL_IDENTITY_CONFLICT","B":"CANCEL_IDENTITY_CONFLICT"},dict(c.execute(sa.select(self.g.custody.c.symbol,self.g.custody.c.uncertain_reason).where(self.g.custody.c.market=="KR")).all()))
    def test_sell_cancel_collision_after_buy_release_fences_existing_cash(self):
        from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery
        from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox
        from trader.execution_state import SemanticActionIdentity
        self.setup_order();self.assertEqual("CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY",self.apply(0))
        with self.engine.begin() as c:c.execute(self.g.custody.update().where(self.g.custody.c.market=="KR",self.g.custody.c.symbol=="B").values(holding=5,orderable=5))
        ident=SemanticActionIdentity("practice",self.account,"KR",self.scope.epoch,"PB1","life3","SELL:TP1",self.scope.trading_date)
        self.assertEqual("RESERVED_NOT_DISPATCH_AUTHORIZED",self.g.reserve_sell(scope=self.scope,identity=ident,symbol="B",attempt_id="sell",client_order_key="sell-key",qty=1,writer_term=1,custody_snapshot_id="snap",verified_fresh_custody=True).status)
        self.assertEqual("ACK_BOUND_NO_DISPATCH",IsolatedSettlementInbox(self.g).bind_ack(identity=ident,symbol="B",attempt_id="sell",client_key="sell-key",broker_order_no="sell-original",exchange="KRX",proof_digest="sell-proof",authoritative_ack=True))
        p=TerminalCancellationEvidence("sell-original","cancel-original","sell-key",self.scope.trading_date,"KRX",1,0,1,0,"sell-cancel",True)
        self.assertEqual("CANCEL_IDENTITY_CONFLICT_FENCED",IsolatedCancelRecovery(self.g).apply(identity=ident,symbol="B",attempt_id="sell",proof=p))
        self.assertEqual("ACCOUNT_CANCEL_CONFLICT",self.reserve_buy("b","B",cash_snapshot_id="cash2"))
        with self.engine.connect() as c:self.assertFalse(c.execute(sa.select(self.g.reservations.c.terminal).where(self.g.reservations.c.attempt_id=="sell")).scalar_one())
    def test_full_release_digest_compatible_with_previous_version(self):
        from dataclasses import asdict
        from trader.compact_core_v4.settlement_inbox import _digest
        self.setup_order();self.inbox.drain(self.receive(self.obs(1)));self.inbox.drain(self.receive(self.obs(3)))
        p=self.proof()
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",IsolatedBuyCashRefresh(self.buy).refresh(identity=self.ident,symbol="A",attempt_id="a",proof=p))
        expected=_digest(dict(action=self.ident.action_key,symbol="A",attempt_id="a",proof={k:str(v) if isinstance(v,Decimal) else v for k,v in asdict(p).items()}))
        with self.engine.connect() as c:self.assertEqual(expected,c.execute(sa.select(self.buy.cash_refreshes.c.proof_digest)).scalar_one())
    def test_late_fill_after_verified_cancel_fences_cash_before_new_buy(self):
        self.setup_order();self.inbox.drain(self.receive(self.obs(1)))
        self.assertEqual("CASH_REFRESHED_CANCELLED_BUY_NO_ORDER_AUTHORITY",self.apply(1))
        d=self.receive(self.obs(2))
        self.assertEqual("CONFLICT",self.inbox.drain(d))
        self.assertEqual("CASH_UNPROVEN",self.reserve_buy("b","B",cash_snapshot_id="cash2",qty=1))
        h,c,r=self.state();self.assertEqual((1,"BUY_TERMINAL_FILL_CONFLICT",True),(h["holding"],h["uncertain_reason"],c["uncertain"]))
        self.assertEqual(d,self.receive(self.obs(2)))
        self.assertEqual(c["revision"],self.state()[1]["revision"])
