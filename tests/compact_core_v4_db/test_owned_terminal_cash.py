"""Reproduce terminal BUY source ownership gap using exact #849 native paths."""
from decimal import Decimal
from unittest.mock import patch
import os
import unittest
import sqlalchemy as sa

import test_owned_native_balance_cadence as native
from trader.compact_core_v4.buy_cash_refresh import TerminalBuyCashProof

BASELINE=os.getenv("CC_V4_TERMINAL_CASH_BASELINE")=="1"


class TerminalCashBaseline(native.NativeBalanceCadence):
    def setUp(self):
        if not BASELINE:self.skipTest("predecessor only")
        super().setUp()
        self.cash_calls=0

    def prepare(self,*a,**kw):
        super().prepare(*a,**kw)
        raw=self.rt.refresh_buy_cash
        def manual(*args,**kwargs):
            # The original explicit cash proof is now available, but the
            # owner has not acquired or applied it independently. Current
            # receipt/holdings workers already completed both native fills.
            self.assertEqual(0,self.cash_calls)
            self.cash_calls+=1
            table=self.h.buy.reserved if self.market=="KR" else self.h.c.buy.reserved
            with self.engine.connect() as db:
                row=db.execute(sa.select(table).where(table.c.attempt_id=="a")).mappings().one()
            self.assertEqual((2,False),(row["filled_qty"],row["terminal"]))
            self.assertFalse(any("cash" in name for name in self.driver.health()["lanes"]))
            return raw(*args,**kwargs)
        monitor=patch.object(self.rt,"refresh_buy_cash",side_effect=manual)
        monitor.start();self.addCleanup(monitor.stop)

    def test_kr_full_fill_periodic_balance_needs_external_terminal_cash(self):
        super().test_kr_native_buy_partial_and_full_account_admission()
        self.assertEqual(1,self.cash_calls)
        self.assertIn(self.h.candidate,self.rt._workset.pb1_holdings)
        print("OWNED_TERMINAL_CASH_PREDECESSOR",dict(market="KR",load=self.n,native_buy=1,
            partial_full=True,owned_cash_source_calls=0,manual_native_terminal_cash=1,
            automatic_after_cash_holding_admitted=True,duplicate0=True),flush=True)

    def test_us_full_fill_and_balance_no_cash_source_or_activation(self):
        super().test_us_native_buy_partial_and_full_no_unproved_admission()
        h=self.h;c=h.c
        self.assertEqual(0,self.cash_calls)
        with c.engine.connect() as db:
            row=db.execute(sa.select(c.buy.reserved).where(c.buy.reserved.c.attempt_id=="a")).mappings().one()
        self.assertEqual((2,False),(row["filled_qty"],row["terminal"]))
        self.assertNotIn(c.symbol,self.rt._workset.pb1_holdings)
        self.assertFalse(any("cash" in name for name in self.driver.health()["lanes"]))
        print("OWNED_TERMINAL_CASH_PREDECESSOR",dict(market="US",load=self.n,native_buy=1,
            partial_full=True,owned_cash_source_calls=0,remaining_cash_reserved=True,
            new_holding_not_admitted=True,duplicate0=True),flush=True)
        # This existing isolated fixture API is explicitly a synthetic
        # independent adapter assertion, not a real original cash source.
        # A self-asserted digest+amount is accepted by its current contract;
        # the new owned source must NOT treat this as native authentication.
        cost=c.inputs["limit_price"]*2
        proof=TerminalBuyCashProof("cash","synthetic-only-cash",2,1,"92","NASD","USD",cost,
            Decimal("0.25"),Decimal(500)-cost-Decimal("0.25"),
            "fixture-only-no-original-account-or-fee-page",True,True)
        self.assertEqual("CASH_REFRESHED_FULL_BUY_NO_ORDER_AUTHORITY",self.rt.refresh_buy_cash(
            identity=c.inputs["identity"],symbol=c.symbol,attempt_id="a",client_key="a",proof=proof))
        self.assertEqual(1,self.cash_calls)
        print("US_TERMINAL_CASH_EXISTING_FIXTURE_ASSERTION",dict(load=self.n,
            synthetic_proof_accepted=True,original_source_proven=False,order_authority=False),flush=True)
