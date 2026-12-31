from decimal import Decimal
from test_owned_intraday_sell_cash_baseline import IntradaySellCashBaseline

class IntradaySellCashWorkerBaseline(IntradaySellCashBaseline):
    def test_owned_partial_sell_cash_gap(self):
        self.prepare("US",block_balance=False,seed_debt=False)
        h=self.h;c=h.c;symbol=h.symbols[0]
        self.advance(1);self.verified(1);self.hold_wave(self.healthy)
        identity=self.native_soft_sell(symbol)
        self.receipt_partial_sell(identity,symbol,2)
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        self.receipt_partial_sell(identity,symbol,5)
        with self.lock:self.provider_rows[symbol]=(5,5)
        self.advance(5);self.verified(2)
        self.assertEqual((5,5,False),self.position_state(symbol))
        hp=self.update_holdings(symbol)
        self.hold_wave(self.healthy)
        self.cash_clock[0]+=10
        self.until(lambda:self.cash_worker.health()["status"]=="NO_TERMINAL_BUY")
        self.assertEqual((0,0),(self.source_reads,self.account_reads))
        cash,j=self.cash_state();self.assertTrue(cash["uncertain"]);self.assertEqual(0,j)
        self.assertEqual(1,len(h.fake.requests))
        proof=self.original_cash_source(symbol,5,"299",Decimal("96.00"))
        self.assertEqual("SELL_CASH_REFRESHED_NO_ORDER_AUTHORITY",self.rt.refresh_sell_cash(proof))
        fresh,j=self.cash_state()
        self.assertEqual((False,1,979250000),(fresh["uncertain"],j,fresh["spendable_micros"]))
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_OWNED_SELL_CASH_PARENT_BASELINE",dict(load=self.n,native_terminal=True,owned_cash_unproven=True,
            missing_native_sell_source=True,manual_cash_once=True,account_GETs=len(self.calls),duplicate=0),flush=True)
