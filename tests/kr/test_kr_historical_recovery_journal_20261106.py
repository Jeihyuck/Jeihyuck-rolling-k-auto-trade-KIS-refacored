"""KR historical recovery lanes: practice default-on, durable proof or fail-closed."""

import os
from datetime import date
from types import SimpleNamespace

import pytest

from trader.kr.historical_recovery_journal import (
    RecoveryLane, choose_historical_lane, lane_enabled,
    record_historical_result,
)


class UnexpectedEngine:
    @property
    def dialect(self):
        raise AssertionError("Disabled lane must not touch the DB")


def test_practice_default_on_and_real_off(monkeypatch):
    monkeypatch.delenv("KR_HISTORICAL_RECOVERY_ONCE_ENABLED", raising=False)
    monkeypatch.setenv("KIS_ENV", "practice")
    assert lane_enabled("practice")
    assert not lane_enabled("real")
    monkeypatch.setenv("KIS_ENV", "real")
    assert not lane_enabled("practice")
    monkeypatch.delenv("KIS_ENV")
    assert not lane_enabled("practice")


def test_explicit_zero_emergency_legacy_no_extra_db_or_broker_io(monkeypatch):
    monkeypatch.setenv("KR_HISTORICAL_RECOVERY_ONCE_ENABLED", "0")
    monkeypatch.setenv("KIS_ENV", "practice")
    assert not lane_enabled("practice")
    lane = choose_historical_lane(
        engine=UnexpectedEngine(), kis=object(), env="practice",
        strategy="pb1_pullback_close", trading_date=date(2026, 11, 6),
    )
    assert lane.mode == "LEGACY"
    assert lane.historical_recovery


def test_no_us_or_real_money_activation(monkeypatch):
    monkeypatch.setenv("KR_HISTORICAL_RECOVERY_ONCE_ENABLED", "1")
    monkeypatch.setenv("KIS_ENV", "real")
    assert not lane_enabled("practice")
    monkeypatch.setenv("KIS_ENV", "practice")
    assert not lane_enabled("real")
    assert lane_enabled("practice")


@pytest.mark.parametrize("mode,historical,can_buy", [
    ("FULL", True, True),
    ("LEGACY", True, True),
    ("CURRENT_ONLY", False, True),
    ("CURRENT_ONLY_BLOCK", False, False),
])
def test_state_semantics_never_treat_incomplete_recovery_as_buy_proof(
    mode, historical, can_buy,
):
    lane = RecoveryLane(mode, job_key="key", fencing_token="nonce")
    assert lane.historical_recovery is historical
    assert lane.allow_buy_from_recovery is can_buy


def test_only_claimed_full_recovery_can_persist_terminal_state():
    assert not record_historical_result(
        engine=UnexpectedEngine(),
        lane=RecoveryLane("FULL"),
        result={"ok": True, "historical_repair_fastpath": True},
    )
    assert not record_historical_result(
        engine=UnexpectedEngine(),
        lane=RecoveryLane("CURRENT_ONLY_BLOCK"),
        result={"ok": True},
    )


def test_read_only_current_lane_is_not_implicitly_historical_complete():
    assert record_historical_result(
        engine=UnexpectedEngine(),
        lane=RecoveryLane("CURRENT_ONLY"),
        result={"ok": True},
    )


@pytest.mark.parametrize("lane_name,full", [("FULL", True), ("CURRENT_ONLY", False)])
def test_pr326_buy_requires_both_durable_history_and_fresh_current_tick(lane_name, full):
    from trader.kr.historical_recovery_journal import current_tick_reconcile_proves_buy_safe

    lane = RecoveryLane(lane_name, "journal-key", "nonce")
    proof = {
        "ok": True,
        "historical_recovery_executed": full,
        "historical_repair_fastpath": True,
        "current_only_fresh_broker_proven": not full,
        "frozen_contract_invariant_violations": 0,
        "guard_reason": None,
        "degraded": None,
        "unresolved_broker_activity": False,
    }
    assert current_tick_reconcile_proves_buy_safe(
        lane=lane, result=proof, durable_record_ok=True,
    )
    assert not current_tick_reconcile_proves_buy_safe(
        lane=lane, result=proof, durable_record_ok=False,
    )
    assert not current_tick_reconcile_proves_buy_safe(
        lane=lane, result=None, durable_record_ok=True,
    )
    for change in (
        {"ok": False},
        {"degraded": "KIS_DAILY_CCLD_TIMEOUT"},
        {"guard_reason": "UNRESOLVED_ACCOUNT"},
        {"unresolved_broker_activity": True},
        {"frozen_contract_invariant_violations": 1},
        {"historical_recovery_executed": not full},
        {"current_only_fresh_broker_proven": False} if not full else {"ok": False},
    ):
        assert not current_tick_reconcile_proves_buy_safe(
            lane=lane, result={**proof, **change}, durable_record_ok=True,
        ), change
    if not full:
        # Current-day fresh authenticated broker truth replaces historical
        # imported-cycle parity as the only all-account BUY gate.
        assert current_tick_reconcile_proves_buy_safe(
            lane=lane, result={**proof, "historical_repair_fastpath": False},
            durable_record_ok=True,
        )


def test_runner_pre_and_post_sell_paths_use_current_tick_reconciliation_gate():
    import inspect
    from trader.pb1_runner import run_once

    source = inspect.getsource(run_once)
    assert "current_tick_reconcile_proves_buy_safe(" in source
    assert "if not _pre_verified:" in source
    assert "if not _post_verified:" in source
    assert "_kr_post_exit_reconcile_ok = False" in source


def test_retired_september_account_orders_are_not_october_account_blockers():
    """2026-11-06 retirement: only proven foreign Epoch orders are ignored.

    The September practice account is ENDED, while an old ACKED order and
    open positions remain for audit. A missing/ambiguous owner must still
    block; the October live account must never inherit the old ACK.
    """
    from trader.kr.recovery_scope_20261104 import (
        KRRecoveryScope, relevant_open_orders_for_scope,
    )
    scope = KRRecoveryScope(
        env="practice",
        account_key="practice:new-fixture-acct:01",
        trading_epoch_id="fixture-current-epoch-20261025",
    )
    old_epoch = "fixture-retired-epoch-20260921"
    current = scope.trading_epoch_id
    orders = [
        {"order_id": "old-ack", "code": "028050", "env": "practice",
         "strategy": "pb1_pullback_close", "position_cycle_id": "old-cycle",
         "portfolio_epoch_id": "old-portfolio", "trading_epoch_id": old_epoch},
        {"order_id": "new-ack", "code": "122630", "env": "practice",
         "strategy": "pb1_pullback_close", "position_cycle_id": "new-cycle",
         "portfolio_epoch_id": "new-portfolio", "trading_epoch_id": current},
        {"order_id": "unowned-ack", "code": "293490", "env": "practice",
         "strategy": "pb1_pullback_close", "position_cycle_id": None,
         "portfolio_epoch_id": "", "trading_epoch_id": old_epoch},
    ]
    portfolios = {
        "old-portfolio": {
            "portfolio_epoch_id": "old-portfolio", "env": "practice",
            "account_id": "practice:old-fixture-acct:01",
            "strategy": "pb1_pullback_close", "trading_epoch_id": old_epoch,
            "status": "ENDED",
        },
        "new-portfolio": {
            "portfolio_epoch_id": "new-portfolio", "env": "practice",
            "account_id": scope.account_key,
            "strategy": "pb1_pullback_close", "trading_epoch_id": current,
            "status": "ACTIVE",
        },
    }
    filtered = relevant_open_orders_for_scope(
        orders=orders, portfolios=portfolios, scope=scope,
    )
    assert [x["order_id"] for x in filtered] == ["new-ack", "unowned-ack"]
    # Only known old account/epoch evidence can be safely filtered;
    # an unscoped historical order is NOT proof of another account.


def test_diagnostic_first_failing_gate_and_deadline_boundaries():
    from trader.kr.historical_recovery_journal import current_tick_reconcile_buy_block_reason
    from trader.kr.critical_path_trace import tick_deadline_evidence
    lane = RecoveryLane("CURRENT_ONLY")
    proof = dict(ok=True, historical_recovery_executed=False,
                 frozen_contract_invariant_violations=0,
                 current_only_fresh_broker_proven=True)
    assert current_tick_reconcile_buy_block_reason(lane=lane, result=proof, durable_record_ok=True) is None
    assert current_tick_reconcile_buy_block_reason(lane=lane, result=proof, durable_record_ok=False) == "DURABLE_HISTORICAL_PROOF_MISSING"
    assert current_tick_reconcile_buy_block_reason(lane=lane, result=None, durable_record_ok=True) == "RECONCILE_RESULT_MISSING"
    for change, reason in [
        ({"ok": False}, "RECONCILE_NOT_OK"),
        ({"degraded": "READ_TIMEOUT"}, "RECONCILE_DEGRADED"),
        ({"frozen_contract_invariant_violations": None}, "FROZEN_CONTRACT_PROOF_MISSING_OR_VIOLATED"),
        ({"historical_recovery_executed": True}, "HISTORICAL_EXECUTION_MODE_MISMATCH"),
        ({"current_only_fresh_broker_proven": False}, "FRESH_CURRENT_BROKER_PROOF_MISSING"),
    ]:
        assert current_tick_reconcile_buy_block_reason(lane=lane, result={**proof, **change}, durable_record_ok=True) == reason
    evidence = tick_deadline_evidence(origin=100.0, deadline=700.0,
        serial_started=101.0, observed_end=701.0, watchdog_call_started=102.0,
        watchdog_timeout_sec=600, run_row_started=152.0, run_row_finished=154.0,
        last_stage="entry.candidate_scoped_compute", failure_kind="TICK_TIMEOUT")
    assert evidence["shared_budget_ms"] == 600000
    assert evidence["serial_elapsed_ms"] == 600000
    assert evidence["watchdog_call_elapsed_ms"] == 599000
    assert evidence["run_row_finish_offset_ms"] == 54000
    assert evidence["run_row_write_ms"] == 2000
    assert evidence["shared_deadline_remaining_ms"] == -1000
    assert evidence["last_stage_cause_proven"] is False
    incomplete = tick_deadline_evidence(origin=100.0, deadline=700.0,
        serial_started=101.0, observed_end=700.0, watchdog_call_started=102.0,
        watchdog_timeout_sec=600, run_row_started=152.0, run_row_finished=None,
        last_stage="runner.tick_start", failure_kind="TICK_TIMEOUT")
    assert incomplete["run_row_write_ms"] is None
    assert incomplete["run_row_finish_offset_ms"] is None
