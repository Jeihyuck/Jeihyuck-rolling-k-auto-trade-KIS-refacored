"""Actual detached missing automatic CLOSE invocation on #861."""
from datetime import timedelta
from time import sleep
import owned_close_controller_fixture as fixture
class AutomaticCloseBaseline(fixture.OwnedCloseFixture):
    def gap(self,v):
        d=v["driver"];self.assertEqual("ACTIVE_THREADS",d.health()["worker_state"])
        # US native last-start reserves 16 seconds before official close;
        # that is not the CLOSE trigger. KR and US preserve their exact
        # original lane policy while the actual driver remains running.
        from trader.compact_core_v4.decision_events import Lane
        self.assertEqual(d._protection_gate().window.allows(v["scope"],Lane.PB1_PROTECTION,v["clock"]()),d._native_active())
        if v["market"]=="US":self.assertFalse(d._native_active())
        self.assertEqual(0,self.cash_journals(v))
        v["set_clock"](v["cutoff"]+timedelta(seconds=2));sleep(.25)
        self.assertFalse(d._native_active())
        self.assertEqual("ACTIVE_THREADS",d.health()["worker_state"])
        self.assertEqual(0,self.cash_journals(v))
        self.assertEqual("AM_START",d._recovery._phase)
        self.assertEqual("STOPPED",d.stop(timeout=10).status)
        self.assertFalse(d._bridge._supervisor.gate.is_current(d._bridge._supervisor.owner))
        v["digests"]=v["inject"]();sleep(.25)
        self.assertEqual((["PENDING","PENDING"],[]),self.states(v))
        self.assertEqual(0,self.cash_journals(v))
        print("OWNED_AUTO_CLOSE_BASELINE",dict(market=v["market"],normal=v["normal"],load=self.n,unknown=v["unknown"],
            official_cutoff=v["cutoff"].isoformat(),native_fenced=True,automatic_stop=False,automatic_current=False,
            automatic_cash=False,late_pending=2,duplicates=0),flush=True)
        self.check_close(v)
    def test_kr_regular_known_gap(self):self.gap(self.setup_kr(False))
    def test_kr_regular_unknown_gap(self):self.gap(self.setup_kr(True))
    def test_us_early_known_gap(self):self.gap(self.setup_us(False))
    def test_us_normal_unknown_gap(self):self.gap(self.setup_us(True,normal=True))
