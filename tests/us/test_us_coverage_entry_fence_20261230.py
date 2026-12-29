"""Actual production guard blocks: no broker, DB, or credential access."""
import ast
import logging
import unittest
from pathlib import Path

ROOT=Path(__file__).resolve().parents[2]/"trader/us/runner"
REASON="PROTECTION_COVERAGE_UNVERIFIED"


def nodes(path):
    return ast.walk(ast.parse((ROOT/path).read_text()))


def execute(node, ns):
    exec(compile(ast.Module(body=[node],type_ignores=[]),"<actual guard>","exec"),ns)


class TestCoverageEntryFence(unittest.TestCase):
    def test_parent_protection_failure_dominates_existing_prep_block(self):
        guard=next(n for n in nodes("trade_session_runner.py") if isinstance(n,ast.If)
                   and ast.unparse(n.test)=="_coverage_at_submit and _coverage_at_submit.get('entry_blocked')")
        for ready,override,prior in [(True,True,""),(False,False,"risk_off_entry_block"),
                                     (False,False,"force_entry_block"),(False,False,"DEFENSE_CRASH_ENTRY_BLOCKED")]:
            with self.subTest(prior=prior):
                ns={"_coverage_at_submit":{"entry_blocked":True},
                    "tick_kwargs":dict(entry_can_proceed=ready,session_entry_allowed=ready,
                                       tqqq_policy_override_allowed=override,entry_block_reason=prior),
                    "logger":logging.getLogger("fixture")}
                execute(guard,ns)
                self.assertEqual(REASON,ns["tick_kwargs"]["entry_block_reason"])
                self.assertFalse(ns["tick_kwargs"]["entry_can_proceed"])
                self.assertFalse(ns["tick_kwargs"]["tqqq_policy_override_allowed"])
                self.assertFalse(ns["tick_kwargs"]["session_entry_allowed"])

    def test_rebound_cannot_reenable_buy_when_coverage_unknown(self):
        guard=next(n for n in nodes("trade_tick_runner.py") if isinstance(n,ast.If)
                   and "market_state_overlay.get('market_state') == 'DEFENSE_CRASH_REBOUND'" in ast.unparse(n.test)
                   and "prep_reason" in ast.unparse(n))
        for fenced in (True,False):
            for prior in ("risk_off_entry_block","force_entry_block","DEFENSE_CRASH_ENTRY_BLOCKED"):
                with self.subTest(fenced=fenced,prior=prior):
                    ns={"_coverage_entry_fenced":fenced,"entry_block_reason":REASON if fenced else prior,
                        "market_state_overlay":{"market_state":"DEFENSE_CRASH_REBOUND"},
                        "prep_result_for_overlay":{"trade_block_reason":prior},
                        "entry_can_proceed":False,"allow_new_symbols":False,"logger":logging.getLogger("fixture")}
                    execute(guard,ns)
                    self.assertEqual(not fenced,ns["entry_can_proceed"])
                    self.assertEqual(not fenced,ns["allow_new_symbols"])

    def test_reapply_after_overlay_and_preserve_tqqq_hard_gate(self):
        all_nodes=list(nodes("trade_tick_runner.py"))
        guard=next((n for n in all_nodes if isinstance(n,ast.If) and ast.unparse(n.test)=="_coverage_entry_fenced"
                    and "allow_add_to_existing" in ast.unparse(n)),None)
        self.assertIsNotNone(guard)
        ns={"_coverage_entry_fenced":True,"entry_can_proceed":True,"allow_new_symbols":True,"allow_add_to_existing":True,
            "tqqq_policy_override_allowed":True,"entry_block_reason":"risk_off_entry_block","exit_can_proceed":True,
            "logger":logging.getLogger("fixture")}
        execute(guard,ns)
        self.assertTrue(ns["exit_can_proceed"])
        for key in ("entry_can_proceed","allow_new_symbols","allow_add_to_existing","tqqq_policy_override_allowed"):
            self.assertFalse(ns[key],key)
        self.assertEqual(REASON,ns["entry_block_reason"])
        gate=next(n for n in all_nodes if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=="_tqqq_hard_system_failure" for t in n.targets))
        ns.update({"_tqqq_entry_block_reason":"risk_off_entry_block","recon":{},"balance_circuit":{"entry_can_proceed":True},
                   "daily_notional_available":True,"fills_contract_error":False,"fills_temp_error":False,
                   "real_order_mode":True,"tick_context":type("Context",(),{"remaining_sec":lambda self:99})()})
        execute(gate,ns)
        self.assertTrue(ns["_tqqq_hard_system_failure"])


if __name__=="__main__":unittest.main()
