from dataclasses import replace
from test_owned_zero_cash_composed import ComposedZeroTombstone

class PriorZeroReadyBaseline(ComposedZeroTombstone):
    def test_old_changed_ready_identity_was_not_bound(self):
        self.configured_zero();symbol=self.full_zero();self.book_due("SELL_BOOK_READY")
        with self.cadence._guard:
            ready=self.cadence._sell_book_ready
            self.cadence._sell_book_ready=replace(ready,candidate=replace(ready.candidate,attempt="mutated-ready-attempt"))
        self.advance(5)
        self.until(lambda:len(self.calls)==2 and self.cadence.health()["original_observed_at"]==self.source_clock().isoformat())
        self.assertEqual((0,0,False),self.position_state(symbol))
        self.assertTrue(self.cash_state()[0]["uncertain"]);self.assertEqual(0,self.cash_state()[1])
        self.assertEqual("STOPPED",self.driver.stop(timeout=10).status)
        print("V4_ZERO_PRIOR_READY_DRIFT_WAS_ACCEPTED",dict(load=self.n,changed_ready_attempt=True,zero_predecessor_mutated=True,
            cash_remained_uncertain=True,duplicate=0),flush=True)
