"""KR runner diagnostics and recorded-quantity policy replay; no DB/broker I/O."""
import json
import os
import unittest
from datetime import date, timedelta
from unittest.mock import patch

from trader.kr.us_standard_profit_parity import build_new_swing_parity_contract
from trader.kr.us_v3_runner_active import evaluate_kr_v3_runner
from trader.kr.paper_stop36_policy import OWNER, evaluate_kr_pb1_paper_stop36
from trader.exit_policy.router import apply_swing_exit_decision


class TestKRPolicyEvidence(unittest.TestCase):
    def contract(self):
        with patch.dict(os.environ, {"KIS_ENV": "practice", "KR_SWING_US_PROFIT_MODE": "ACTIVE_PRACTICE"}):
            return build_new_swing_parity_contract(
                strategy_owner="PB1", exit_policy_family="SWING_STAGED_EXIT",
                trade_horizon="SWING", position_action="NEW_POSITION_BUY",
                account_id="fixture-account", trading_epoch_id="fixture-epoch",
                position_cycle_id="fixture-cycle", runner_version="US_V3", code="000001")

    def stages(self, contract, quantities):
        return {stage: {
            "version": "kr_pb1_tp_durable_stage_v1", "stage": stage,
            "contract_sha256": contract["sha256"], "status": "FILLED",
            "target_qty": qty, "cumulative_filled_qty": qty,
            "broker_fill_proven": True, "broker_odno": str(i+1),
            "client_order_key": f"fixture-{i}", "trade_date": "2026-12-01",
        } for i, (stage, qty) in enumerate(zip(
            ("TP1", "TP2", "TP3", "PROFIT_DEFENSE_PARTIAL"), quantities))} | {
            "RUNNER_FINAL": {"status": "NOT_TRIGGERED"}}

    def evaluate(self, contract, states, qty, px, high):
        today = date(2026, 12, 29)
        # Synthetic authoritative-shape daily observations. These reproduce
        # policy conditions, not historical exact KIS high/ATR.
        rows = [{"date": (today-timedelta(days=n)).isoformat(), "high": high,
                 "low": high-5, "close": high-2} for n in range(30, 0, -1)]
        with self.assertLogs("trader.kr.us_v3_runner_active", level="INFO") as captured:
            outcome = evaluate_kr_v3_runner(
                contract=contract, stage_states=states,
                position={"entry_date": "2026-11-28"}, verified_entry_price=100,
                executable_price=px, holding_qty=qty, orderable_qty=qty,
                completed_daily=rows, completed_daily_source="kis",
                today=today, unresolved_sell=False)
        events = [json.loads(line.split(" data=", 1)[1]) for line in captured.output
                  if "[POLICY_DIAGNOSTIC]" in line]
        self.assertEqual(len(events), 1)
        return outcome, events[0]

    def test_completed_quantities_no_duplicate_and_final_signal_preserved(self):
        for initial, sold, remaining, px in (
            (33, (8,6,3,8), 8, 157.91),
            (28, (7,5,3,6), 7, 113.97),
            (9, (2,1,1,2), 3, 106.88),
        ):
            with self.subTest(initial=initial):
                self.assertEqual(initial-sum(sold), remaining)
                c = self.contract()
                states = self.stages(c, sold)
                for _ in range(2):
                    hold, diagnostic = self.evaluate(c, states, remaining, px, px+1)
                    self.assertEqual(hold["action"], "HOLD")
                    self.assertEqual(hold["reason"], "PARTIAL_STAGE_ALREADY_ACTIVE_OR_UNVERIFIED")
                    self.assertEqual(diagnostic["stages"]["PROFIT_DEFENSE_PARTIAL"]["classification"],
                                     "COMPLETED_BROKER_PROVEN")
                    self.assertFalse(diagnostic["order_authorized"])
                    self.assertEqual(diagnostic["proposal_qty"], 0)
                    self.assertFalse(diagnostic["evidence"]["final_conditions"]["R4"])
                # A sufficiently high previous peak gives a fresh R4 signal.
                final, evidence = self.evaluate(c, states, remaining, 105, 180)
                self.assertEqual(final["action"], "ACTIVE_RUNNER")
                self.assertEqual(final["stage"], "RUNNER_FINAL")
                self.assertEqual(final["qty"], remaining)
                self.assertTrue(evidence["evidence"]["final_conditions"]["R4"])
                self.assertFalse(final["order_authorized"])
                # Once durable final becomes pending, no repeat proposal.
                states["RUNNER_FINAL"] = {"status": "ACK"}
                again, evidence = self.evaluate(c, states, remaining, 105, 180)
                self.assertEqual(again["action"], "HOLD")
                self.assertEqual(evidence["proposal_qty"], 0)

    def test_pending_vs_unverified_partial_cannot_create_final(self):
        c = self.contract()
        states = self.stages(c, (8,6,3,8))
        partial = states["PROFIT_DEFENSE_PARTIAL"]
        for status, filled, proven, expected in (
            ("ACK", 0, False, "BROKER_ACCEPTED_PENDING"),
            ("PARTIAL_FILLED", 2, False, "BROKER_ACCEPTED_PENDING"),
            ("FILLED", 7, False, "UNVERIFIED_OR_UNSETTLED"),
            ("FILLED", 8, True, "COMPLETED_BROKER_PROVEN"),
        ):
            with self.subTest(status=status, filled=filled):
                partial.update(status=status,cumulative_filled_qty=filled,broker_fill_proven=proven)
                result, evidence = self.evaluate(c, states, 8, 105, 180)
                self.assertEqual(evidence["stages"]["PROFIT_DEFENSE_PARTIAL"]["classification"],expected)
                self.assertEqual(result["action"], "ACTIVE_RUNNER" if status == "FILLED" and filled == 8 else "HOLD")
                self.assertFalse(result["order_authorized"])
        partial["contract_sha256"] = "wrong"
        _, evidence = self.evaluate(c, states, 8, 158, 159)
        self.assertEqual(evidence["stages"]["PROFIT_DEFENSE_PARTIAL"]["classification"],
                         "UNVERIFIED_OR_UNSETTLED")

    def test_retry_ack_uses_attempt_qty_not_preexisting_stage_fills(self):
        c = self.contract()
        states = self.stages(c, (8,6,3,8))
        stage = states["PROFIT_DEFENSE_PARTIAL"]
        # Durable journal shape after a first attempt filled 2 of 8, original
        # remainder cancelled, then a fresh six-share attempt ACKed.
        stage.update(status="ACK", cumulative_filled_qty=2,
                     broker_fill_proven=False, attempt_base_filled_qty=2,
                     attempt_target_qty=6, attempt_filled_qty=0,
                     client_order_key="fixture-retry", broker_odno="5",
                     cancelled_attempts=[{
                         "client_order_key": "fixture-old", "broker_odno": "4",
                         "trade_date": "2026-12-01", "requested_qty": 8,
                         "filled_qty": 2, "cancelled_qty": 6, "open_qty": 0,
                         "source": "KIS_DAILY_CCLD_CANCEL_VERIFIED",
                         "native_row_sha256": "a"*64,
                     }])
        for status, attempt_filled, aggregate in (
            ("ACK", 0, 2), ("PARTIAL_FILLED", 3, 5),
        ):
            with self.subTest(status=status):
                stage.update(status=status, attempt_filled_qty=attempt_filled,
                             cumulative_filled_qty=aggregate)
                outcome, trace = self.evaluate(c, states, 14-aggregate, 105, 180)
                self.assertEqual(outcome["action"], "HOLD")
                self.assertFalse(outcome["order_authorized"])
                self.assertEqual(trace["proposal_qty"], 0)
                report = trace["stages"]["PROFIT_DEFENSE_PARTIAL"]
                self.assertEqual(report["classification"], "BROKER_ACCEPTED_PENDING")
                self.assertEqual(report["attempt_base_filled_qty"], 2)
                self.assertEqual(report["attempt_target_qty"], 6)
                self.assertEqual(report["attempt_filled_qty"], attempt_filled)
                self.assertTrue(report["attempt_qty_verified"])

        stage.update(status="ACK", attempt_filled_qty=0, cumulative_filled_qty=2)
        retry = dict(stage)
        for bad in (
            {"attempt_base_filled_qty": 3},
            {"attempt_target_qty": 7},
            {"attempt_filled_qty": 1},
            {"attempt_filled_qty": True},
            {"attempt_filled_qty": None},
            {"attempt_filled_qty": "0.0"},
            {"attempt_base_filled_qty": None},
            {"status": "PARTIAL_FILLED"},
            {"cumulative_filled_qty": 1},
            {"contract_sha256": "wrong"},
            {"broker_odno": ""},
            {"broker_fill_proven": True},
        ):
            with self.subTest(bad=bad):
                states["PROFIT_DEFENSE_PARTIAL"] = {**retry, **bad}
                outcome, trace = self.evaluate(c, states, 12, 105, 180)
                self.assertEqual(outcome["action"], "HOLD")
                self.assertFalse(outcome["order_authorized"])
                self.assertEqual(trace["stages"]["PROFIT_DEFENSE_PARTIAL"]["classification"],
                                 "UNVERIFIED_OR_UNSETTLED")
        # Missing half of the retry tuple is not a legacy first-attempt record.
        for field in ("attempt_base_filled_qty", "attempt_target_qty", "attempt_filled_qty"):
            with self.subTest(missing=field):
                states["PROFIT_DEFENSE_PARTIAL"] = {k: v for k,v in retry.items() if k != field}
                _, trace = self.evaluate(c, states, 12, 105, 180)
                self.assertEqual(trace["stages"]["PROFIT_DEFENSE_PARTIAL"]["classification"],
                                 "UNVERIFIED_OR_UNSETTLED")

    def stop_position(self, qty, stop=94):
        return {"code":"000001", "strategy":OWNER,"exit_policy_family":"SWING_STAGED_EXIT",
                "position_cycle_id":"fixture-cycle", "portfolio_epoch_id":"fixture-epoch",
                "entry_exit_plan_json":{"exit_policy_family":"SWING_STAGED_EXIT"},
                "position_meta":{"initial_stop_price":stop}, "avg_buy_price":100,
                "qty":qty, "orderable_qty":qty}

    def stop(self, pos, px, tick):
        outcome = evaluate_kr_pb1_paper_stop36(pos, mark=px, env="practice",
                                               strategy_owner=OWNER, tick_id=tick)
        pos["position_meta"].update(outcome.update_meta)
        return outcome

    def test_soft_stop_distinct_tick_recovery_and_hard_precedence(self):
        exc = self.stop_position(34)
        self.assertEqual(self.stop(exc, 96.49, "a").sell_qty, 0)
        duplicate = self.stop(exc, 96.49, "a")
        self.assertEqual((duplicate.sell_qty, duplicate.soft_breach_count), (0,1))
        recovered = self.stop(exc, 97.19, "b")
        self.assertEqual((recovered.sell_qty, recovered.soft_breach_count), (0,0))
        self.assertEqual(self.stop(exc, 96.5, "c").sell_qty, 0)
        self.assertEqual(self.stop(exc, 96.5, "d").sell_qty, 17)
        hanmi = self.stop_position(38)
        self.stop(hanmi, 96.5, "a")
        self.assertEqual(self.stop(hanmi, 96.5, "b").sell_qty,19)
        # Apply only a simulated authoritative completion marker, not order placement.
        hanmi["position_meta"].update(kr_paper_stop36_soft_done=True,
                                       kr_paper_stop36_soft_done_cycle="fixture-cycle")
        hanmi.update(qty=19,orderable_qty=19)
        self.assertEqual(self.stop(hanmi,95,"c").sell_qty,0)
        self.assertEqual(self.stop(hanmi,94,"d").sell_qty,19)
        strict = self.stop_position(34, stop=97.5)
        self.assertEqual(self.stop(strict,97.4,"a").sell_qty,34)

    def test_completed_soft_stop_same_cycle_and_old_cycle_not_inherited(self):
        # Observed quantity shapes from two independent current-cycle soft exits;
        # marks and frozen stops below are policy fixtures, not KIS replay.
        for initial, sold, mark in ((19, 9, 95.01), (9, 4, 96.28)):
            with self.subTest(initial=initial):
                pos = self.stop_position(initial)
                self.stop(pos, 96.5, "a")
                self.assertEqual(self.stop(pos, 96.5, "b").sell_qty, sold)
                pos["position_meta"].update(kr_paper_stop36_soft_done=True,
                                           kr_paper_stop36_soft_done_cycle="fixture-cycle")
                remaining = initial - sold
                pos.update(qty=remaining, orderable_qty=remaining)
                self.assertEqual((self.stop(pos, mark, "c").sell_qty,
                                  self.stop(pos, mark, "d").sell_qty), (0,0))
                self.assertEqual(self.stop(pos, 94, "e").sell_qty, remaining)
                # A stale prior-cycle completion cannot suppress a new
                # position's independently observed first soft exit.
                pos.update(position_cycle_id="fixture-new-cycle",
                           qty=initial, orderable_qty=initial)
                self.assertEqual(self.stop(pos, 96.5, "new-a").sell_qty, 0)
                self.assertEqual(self.stop(pos, 96.5, "new-b").sell_qty, sold)

    def test_swing_hold_vs_hard_stop_is_policy_not_broker_failure(self):
        pos = {"code":"000001","qty":10,"orderable_qty":10,"avg_buy_price":100,
               "position_meta":{"tp1_done":True,"tp2_done":True}}
        policy = {"max_hold_days":10, "trend_strong":False, "partial_sell_rules":[]}
        kwargs = dict(ret_pct=-4.99,current_r=-.3,highest_ret_pct=2.0,days_held=1,
                      effective_stop=94,ma20=101)
        decision = apply_swing_exit_decision(pos,95.01,policy,stop_hit=False,**kwargs)
        self.assertFalse(decision["exit_ok"])
        self.assertEqual(decision.get("qty",0),0)
        hard = apply_swing_exit_decision(pos,94,policy,stop_hit=True,**kwargs)
        self.assertTrue(hard["exit_ok"])
        self.assertEqual(hard["qty"],10)


if __name__ == "__main__":
    unittest.main()
