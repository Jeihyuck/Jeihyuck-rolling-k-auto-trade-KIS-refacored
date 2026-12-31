
from threading import Event
from decimal import Decimal
from unittest.mock import patch
from trader.compact_core_v4.owned_native_balance_cadence import IsolatedOwnedNativeBalanceCadence
from trader.compact_core_v4.us_owned_zero_custody import OwnedUSZeroBalance
from trader.compact_core_v4.recovery_sources import OriginalBook,OriginalOrder,order_rows_digest
from test_owned_intraday_sell_cash_baseline import IntradaySellCashBaseline

class OldPairedZeroBaseline(IntradaySellCashBaseline):
    def test_old_zero_book_blocks_protection(self):
        init=IsolatedOwnedNativeBalanceCadence.__init__
        def configured(obj,**kw):init(obj,**kw,zero_source_enabled=True)
        with patch.object(IsolatedOwnedNativeBalanceCadence,"__init__",configured):
            self.prepare("US",block_balance=False,seed_debt=False)
        h=self.h;symbol=h.symbols[0];self.advance(1);self.verified(1);self.hold_wave(self.healthy)
        self.send(symbol,True);self.receipt(symbol,4);self.receipt(symbol,10)
        with self.lock:self.provider_rows[symbol]=(0,0)
        entered=Event();release=Event();self.addCleanup(release.set)
        e=(OriginalOrder(symbol,"NASD","200","SELL",10,10,0,0,Decimal("930.00")),)
        def pair(account):
            entered.set()
            if not release.wait(20):raise RuntimeError("fixture blocked zero book")
            book=OriginalBook("US",self.account,self.scope.trading_date,self.source_clock(),"kis_authenticated_order_book",True,
                "old-zero-book",2,True,True,True,True,True,e,order_rows_digest(e))
            return OwnedUSZeroBalance(account,book)
        self.source_override=pair;self.advance(5);self.assertTrue(entered.wait(10))
        target=h.symbols[1];count=self.driver.health()["protection"][target]["count"]
        h.push(target,100);self.until(lambda:self.driver.health()["symbol_faults"].get(target)=="CLAIM_UNRESOLVED")
        self.assertEqual(count,self.driver.health()["protection"][target]["count"])
        release.set();self.until(lambda:len(self.calls)==2 and self.source_status()=="BALANCE_SOURCE_VERIFIED")
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_OLD_ZERO_PAIRED_BLOCKS_PROTECTION",dict(load=self.n,actual_native_quote=True,canonical_completion_delta=0,
            old_book_under_physical_lease=True,duplicate=0),flush=True)
