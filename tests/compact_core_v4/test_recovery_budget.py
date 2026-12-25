import unittest
from types import SimpleNamespace
from trader.compact_core_v4.recovery_budget import BoundaryRecoveryBudget, RecoveryBudgetExpired


class RecoveryBudgetContract(unittest.TestCase):
    def test_native_boundary_limits_and_shared_deadline(self):
        t = [100.]
        clock = lambda: t[0]
        am = BoundaryRecoveryBudget.start("AM_START", clock=clock)
        close = BoundaryRecoveryBudget.start("CLOSE", clock=clock)
        self.assertEqual((110, 145), (am.deadline, close.deadline))
        t[0] = 106
        self.assertEqual(3.75, am.require("original", reserve=.25))
        t[0] = 110.1
        with self.assertRaisesRegex(RecoveryBudgetExpired, "balance"):
            am.require("balance")
        self.assertEqual("balance", am.stage)
        self.assertAlmostEqual(34.9, close.require("close"))
    
    def test_no_sql_after_deadline(self):
        t = [0.]
        budget = BoundaryRecoveryBudget.start("AM_START", clock=lambda: t[0])
        class NoIO:
            @property
            def dialect(self):
                raise AssertionError("expired must stop before connection access")
        t[0] = 10.
        with self.assertRaisesRegex(RecoveryBudgetExpired, "late"):
            budget.prepare(NoIO(), "late")
    
    def test_reserve_and_invalid_phase(self):
        t = [9.8]
        b = BoundaryRecoveryBudget(10, lambda: t[0])
        with self.assertRaises(RecoveryBudgetExpired):
            b.prepare(SimpleNamespace(dialect=SimpleNamespace(name="sqlite")), "commit", reserve=.25)
        for invalid in ("AM", "INTRADAY", None):
            with self.assertRaises(ValueError):
                BoundaryRecoveryBudget.start(invalid)
        for invalid in (float("nan"), float("inf"), True):
            with self.assertRaises(ValueError):
                BoundaryRecoveryBudget(invalid)
