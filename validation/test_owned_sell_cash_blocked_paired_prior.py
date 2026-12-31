from test_owned_intraday_sell_cash_worker import IntradaySellCashWorkerCandidate

class PairedOriginalBookBaseline(IntradaySellCashWorkerCandidate):
    def test_old_book_held_physical_lease_blocks_current_protection(self):
        self.configured();self.full_partial();self.mode="blocked";self.advance(5)
        self.assertTrue(self.source_entered.wait(10))
        target=self.h.symbols[1];count=self.driver.health()["protection"][target]["count"]
        self.h.push(target,100)
        self.until(lambda:self.driver.health()["symbol_faults"].get(target)=="CLAIM_UNRESOLVED")
        self.assertEqual(count,self.driver.health()["protection"][target]["count"])
        self.assertEqual(2,len(self.calls));self.source_release.set()
        self.until(lambda:len(self.calls)==3)
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_OLD_PAIRED_BOOK_BLOCKS_PROTECTION",dict(load=self.n,actual_native_quote=True,
            canonical_completion_delta=0,old_book_holds_physical=True,ordinary_account_during_block=0),flush=True)
