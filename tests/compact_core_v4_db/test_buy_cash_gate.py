import unittest
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from unittest.mock import patch
import sqlalchemy as sa
from trader.compact_core_v4.decision_events import Scope
from trader.compact_core_v4.buy_cash_gate import IsolatedBuyCashGate
from trader.execution_state import SemanticActionIdentity
import test_reservation_gateway as fixturemod

class BuyCashGateTest(unittest.TestCase):
    count=fixturemod.ReservationGatewayContract.count
    def setUp(self):
        fixturemod.ReservationGatewayContract.setUp(self)
        self.buy=IsolatedBuyCashGate(self.g)
        self.g.metadata.create_all(self.engine)
        with self.engine.begin() as c:
            c.execute(self.g.custody.update().values(holding=0,orderable=0))
            for market,currency,owner in (("KR","KRW","PB1"),("US","USD","US_STANDARD")):
                c.execute(self.buy.cash.insert().values(market=market,account=self.account,currency=currency,epoch=self.scope.epoch,snapshot_id="cash",spendable_micros=100_000_000,uncertain=False))
                for symbol,life in (("A","newA"),("B","newB")):
                    c.execute(self.g.binding.insert().values(market=market,account=self.account,epoch=self.scope.epoch,owner=owner,lifecycle=life,symbol=symbol))
    def tearDown(self):fixturemod.ReservationGatewayContract.tearDown(self)
    def reserve_buy(self,attempt="a",symbol="A",market="KR",**changes):
        scope=Scope(market,self.scope.account,self.scope.trading_date,self.scope.epoch)
        identity=SemanticActionIdentity("practice",self.account,market,scope.epoch,"PB1" if market=="KR" else "US_STANDARD","new"+symbol,"BUY_ENTRY:ENTRY" if market=="KR" else "ENTRY",scope.trading_date)
        args=dict(scope=scope,identity=identity,symbol=symbol,attempt_id=attempt,client_order_key="key-"+attempt,qty=3,limit_price=Decimal(20),fee_buffer=Decimal(1),currency="KRW" if market=="KR" else "USD",writer_term=1,cash_snapshot_id="cash",custody_snapshot_id="snap",verified_fresh_cash=True,verified_entry_authorized=True)|changes
        return self.buy.reserve_initial_buy(**args).status
    def test_concurrent_new_buys_share_same_account_cash(self):
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=[x.result() for x in (pool.submit(self.reserve_buy,"a","A"),pool.submit(self.reserve_buy,"b","B"))]
        self.assertCountEqual(["CASH_RESERVED_NOT_DISPATCH_AUTHORIZED","INSUFFICIENT_UNRESERVED_CASH"],results)
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.g.actions))
    def test_exact_replay_conflict_and_other_market_currency(self):
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy())
        self.assertEqual("ALREADY_RESERVED",self.reserve_buy())
        self.assertEqual("ATTEMPT_ID_CONFLICT",self.reserve_buy(qty=2))
        self.assertEqual("SYMBOL_BUY_PENDING",self.reserve_buy("b"))
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("us",market="US",limit_price=Decimal("20.000001"),fee_buffer=Decimal("0.000001")))
        with self.engine.connect() as c:
            v=c.execute(sa.select(self.buy.reserved.c.reserved_micros).where(self.buy.reserved.c.attempt_id=="us")).scalar_one()
        self.assertEqual(60_000_004,v)
    def test_missing_cash_or_policy_and_bad_decimal_fail_closed(self):
        self.assertEqual("UNPROVEN_BUY_SCOPE_OR_INPUT",self.reserve_buy(verified_entry_authorized=False))
        self.assertEqual("CASH_UNPROVEN",self.reserve_buy(cash_snapshot_id="old"))
        self.assertEqual("UNPROVEN_EXACT_CASH_AMOUNT",self.reserve_buy(limit_price=Decimal("20.5")))
        self.assertEqual("UNPROVEN_EXACT_CASH_AMOUNT",self.reserve_buy(market="US",limit_price=Decimal("20.0000001")))
        self.assertEqual(0,self.count(self.g.actions))
    def test_native_claim_and_cash_reserve_rollback(self):
        original=self.g.claims.acquire
        def fail(*args,**kw):
            self.assertTrue(original(*args,**kw).acquired)
            raise RuntimeError("fixture failure")
        with patch.object(self.g.claims,"acquire",side_effect=fail):
            with self.assertRaises(RuntimeError):self.reserve_buy()
        self.assertEqual(0,self.count(self.g.actions));self.assertEqual(0,self.count(self.buy.reserved))
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy())

    def test_pending_prior_lifecycle_receipt_and_sell_reservation_block(self):
        with self.engine.begin() as c:
            c.execute(self.g.receipts.insert().values(digest="prior",market="KR",account=self.account,symbol="A",attempt_id="old",body={},state="PENDING"))
        self.assertEqual("FILL_EVIDENCE_PENDING",self.reserve_buy())
        with self.engine.begin() as c:
            c.execute(self.g.receipts.update().values(state="APPLIED"))
            c.execute(self.g.reservations.insert().values(market="KR",account=self.account,symbol="A",attempt_id="old",action_key="old-action",writer_term=1,client_key="old-key",requested=1))
        self.assertEqual("PRIOR_SELL_RESERVATION_PENDING",self.reserve_buy())
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("other",symbol="B"))
