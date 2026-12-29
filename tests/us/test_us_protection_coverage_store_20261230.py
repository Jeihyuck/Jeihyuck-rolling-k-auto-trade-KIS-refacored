"""Isolated same-day handoff evidence; no execution authority."""
import tempfile
import unittest
from pathlib import Path
from trader.us.runner.protection_coverage_store import PersistentProtectionCoverage
from tests.us.test_us_protection_coverage_20261230 import tick


class TestPersistentProtectionCoverage(unittest.TestCase):
    def make(self, directory, owner, now, *, boot="boot-one", day="2026-12-29", digest="a"*64):
        return PersistentProtectionCoverage(directory=directory,trade_date=day,
            scope={"env":"practice","account_digest":digest},session=owner,now=now,boot_id=boot)

    def test_actual_gap_survives_am_pm_handoff_and_recovery_history(self):
        with tempfile.TemporaryDirectory() as root:
            am=self.make(root,"am",0)
            am.observe_tick(tick(1),2)
            am.check(100,force=True)
            result=am.end(5000)
            self.assertTrue(result["entry_blocked"])
            pm=self.make(root,"afternoon",7392.931)
            self.assertEqual("SAME_BOOT_OBSERVED",pm.handoff)
            self.assertTrue(pm.check(7392.931,force=True)["entry_blocked"])
            result=pm.observe_tick(tick(7391.931),7393)
            self.assertAlmostEqual(7390.931,result["max_confirmed_gap_sec"],places=3)
            self.assertTrue(any(x.get("gap_classification")=="EVALUATION_GAP_CONFIRMED"
                                for x in result["history"]))
            self.assertFalse(result["entry_blocked"])
            self.assertIn("NOT_ASSESSED",result["dedicated_protection"])
            self.assertTrue((Path(root)/("a"*64+".afternoon.json")).is_file())
    def test_other_account_boot_trade_date_and_corrupt_state_cannot_restore(self):
        with tempfile.TemporaryDirectory() as root:
            am=self.make(root,"am",0);am.observe_tick(tick(1),2);am.end(100)
            for kw in ({"boot":"other"},{"day":"2026-12-30"},{"digest":"b"*64}):
                pm=self.make(root,"afternoon",150,**kw)
                result=pm.check(150,force=True)
                self.assertNotEqual("SAME_BOOT_OBSERVED",pm.handoff)
                self.assertTrue(result["entry_blocked"])
            (Path(root)/("a"*64+".am.json")).write_text("bad json")
            pm=self.make(root,"afternoon",160)
            result=pm.check(160,force=True)
            self.assertNotEqual("SAME_BOOT_OBSERVED",pm.handoff)
            self.assertTrue(result["entry_blocked"])

if __name__=="__main__":unittest.main()
