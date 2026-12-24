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

    def slot_proof(self,capacity=1,digest="a"*64):
        from trader.compact_core_v4.buy_cash_gate import IsolatedSlotAdmission
        return IsolatedSlotAdmission(Scope("US",self.scope.account,self.scope.trading_date,self.scope.epoch),digest,capacity)

    def fund_us_slots(self):
        with self.engine.begin() as c:
            c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(spendable_micros=500_000_000))

    def test_concurrent_us_entries_share_last_slot_not_just_cash(self):
        self.fund_us_slots()
        proof=self.slot_proof()
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=[x.result() for x in (pool.submit(self.reserve_buy,"a","A","US",_slot_admission=proof),
                                         pool.submit(self.reserve_buy,"b","B","US",_slot_admission=proof))]
        self.assertCountEqual(["CASH_RESERVED_NOT_DISPATCH_AUTHORIZED","US_NEW_POSITION_SLOTS_RESERVED"],results)
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.g.actions))
        self.assertEqual(1,self.count(self.buy.slot_budget));self.assertEqual(1,self.count(self.buy.slot_claims))

    def test_slot_budget_restart_writer_and_cash_refresh_do_not_reset(self):
        self.fund_us_slots()
        proof=self.slot_proof()
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy(market="US",_slot_admission=proof))
        self.assertEqual("ALREADY_RESERVED",self.reserve_buy(market="US",_slot_admission=proof))
        self.assertEqual("SLOT_ADMISSION_REQUIRED",self.reserve_buy("b","B","US"))
        self.assertEqual("SLOT_SNAPSHOT_REFRESH_REQUIRED",self.reserve_buy("b","B","US",_slot_admission=self.slot_proof(2)))
        self.assertEqual("SLOT_SNAPSHOT_REFRESH_REQUIRED",self.reserve_buy("b","B","US",_slot_admission=self.slot_proof(digest="b"*64)))
        with self.engine.begin() as c:
            c.execute(self.g.writer.update().where(self.g.writer.c.market=="US").values(term=2))
            c.execute(self.buy.cash.update().where(self.buy.cash.c.market=="US").values(snapshot_id="new-cash"))
            # Synthetic terminal observation alone must not reset native position slots.
            c.execute(self.buy.reserved.update().where(self.buy.reserved.c.attempt_id=="a").values(terminal=True))
        self.engine.dispose()
        self.assertEqual("WRITER_NOT_CURRENT",self.reserve_buy("b","B","US",_slot_admission=proof,cash_snapshot_id="new-cash"))
        self.assertEqual("US_NEW_POSITION_SLOTS_RESERVED",self.reserve_buy("b","B","US",_slot_admission=proof,writer_term=2,cash_snapshot_id="new-cash"))
        self.assertEqual(1,self.count(self.buy.slot_claims))

    def test_slot_budget_cannot_ignore_prior_untracked_attempt(self):
        self.fund_us_slots()
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy(market="US"))
        self.assertEqual("PRIOR_UNTRACKED_BUY_RESERVATION",self.reserve_buy("b","B","US",_slot_admission=self.slot_proof()))
        self.assertEqual(0,self.count(self.buy.slot_budget));self.assertEqual(0,self.count(self.buy.slot_claims))

    def test_slot_reservation_rollback_includes_native_claim_and_cash(self):
        self.fund_us_slots()
        @sa.event.listens_for(self.engine,"before_cursor_execute")
        def fail_insert(conn,cursor,statement,parameters,context,executemany):
            if statement.startswith("INSERT INTO cc_v4_iso_entry_slot_claim"):
                raise RuntimeError("injected slot claim write failure")
        try:
            with self.assertRaises(RuntimeError):self.reserve_buy(market="US",_slot_admission=self.slot_proof())
        finally:sa.event.remove(self.engine,"before_cursor_execute",fail_insert)
        for table in (self.buy.reserved,self.buy.slot_budget,self.buy.slot_claims,self.g.actions,self.g.attempts):
            self.assertEqual(0,self.count(table))
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("b","B","US",_slot_admission=self.slot_proof()))

    def exposure_proof(self,cluster,caps=(),default_cap=None,ai_cap=None,existing=()):
        from dataclasses import replace
        from trader.compact_core_v4.us_projected_exposure import ProjectedExposure
        return replace(self.slot_proof(2),exposure=ProjectedExposure(cluster,existing,caps,default_cap,ai_cap,"snapshot"))

    def test_concurrent_cluster_dollar_reservations_share_account_lock(self):
        self.fund_us_slots()
        proof=self.exposure_proof("HEALTHCARE",caps=(("HEALTHCARE",100_000_000),))
        with ThreadPoolExecutor(max_workers=2) as pool:
            results=[x.result() for x in (pool.submit(self.reserve_buy,"a","A","US",_slot_admission=proof),
                                         pool.submit(self.reserve_buy,"b","B","US",_slot_admission=proof))]
        self.assertCountEqual(["CASH_RESERVED_NOT_DISPATCH_AUTHORIZED","projected_cluster_cap_exceeded"],results)
        self.assertEqual(1,self.count(self.buy.reserved));self.assertEqual(1,self.count(self.buy.slot_claims))

    def test_ai_combined_budget_and_existing_exposure_and_terminal_not_reset(self):
        self.fund_us_slots()
        a=self.exposure_proof("AI_SEMI",ai_cap=140_000_000,existing=(("MEGA_TECH",30_000_000),))
        b=self.exposure_proof("AI_SOFTWARE",ai_cap=140_000_000,existing=(("MEGA_TECH",30_000_000),))
        self.assertEqual(a.exposure.digest,b.exposure.digest)
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy(market="US",_slot_admission=a))
        self.assertEqual("ALREADY_RESERVED",self.reserve_buy(market="US",_slot_admission=a))
        self.assertEqual("ATTEMPT_ID_CONFLICT",self.reserve_buy(market="US",_slot_admission=b))
        with self.engine.begin() as c:
            c.execute(self.buy.reserved.update().where(self.buy.reserved.c.attempt_id=="a").values(terminal=True))
        self.assertEqual("projected_ai_tech_combined_cap_exceeded",self.reserve_buy("b","B","US",_slot_admission=b))
        self.assertEqual("US_PROJECTED_EXPOSURE_REFRESH_REQUIRED",self.reserve_buy("b","B","US",_slot_admission=self.slot_proof(2)))
        self.assertEqual("CASH_RESERVED_NOT_DISPATCH_AUTHORIZED",self.reserve_buy("b","B","US",_slot_admission=self.exposure_proof("HEALTHCARE",ai_cap=140_000_000,existing=(("MEGA_TECH",30_000_000),))))
        self.assertEqual(2,self.count(self.buy.slot_claims))
