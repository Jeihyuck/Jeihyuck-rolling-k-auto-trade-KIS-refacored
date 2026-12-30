"""KR full-historical recovery journal; separate from same-day broker reconciliation.

Enabled by default on a KIS practice runtime. An explicit
KR_HISTORICAL_RECOVERY_ONCE_ENABLED=0 is the emergency legacy override.
Unknown ownership, DB failure or missing proof never licenses the current-only
fast path for new BUYs.
"""
from __future__ import annotations

import hashlib
import json
import logging
import os
from dataclasses import dataclass
from datetime import date, datetime, timezone
from uuid import uuid4
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert

from trader.db.schema import schema_for_engine
from trader.kr.recovery_scope_20261104 import resolve_kr_recovery_scope
from trader.kr.reconcile_guard_classification import broker_reconcile_guard_blocks

logger = logging.getLogger(__name__)
VERSION = "kr_historical_recovery_once_v1"


@dataclass(frozen=True)
class RecoveryLane:
    mode: str
    job_key: str | None = None
    fencing_token: str | None = None
    reason: str = ""

    @property
    def historical_recovery(self) -> bool:
        return self.mode in {"FULL", "LEGACY"}

    @property
    def allow_buy_from_recovery(self) -> bool:
        return self.mode in {"FULL", "LEGACY", "CURRENT_ONLY"}


def lane_enabled(env: str) -> bool:
    return (
        str(env).lower() == "practice"
        and os.getenv("KIS_ENV", "").lower() == "practice"
        and os.getenv("KR_HISTORICAL_RECOVERY_ONCE_ENABLED", "1") == "1"
    )


def _key(*, scope: Any, strategy: str, trading_date: date, lane_name: str = "AM") -> str:
    proof = {
        "version": VERSION, "env": scope.env,
        "account_sha256": hashlib.sha256(scope.account_key.encode()).hexdigest(),
        "epoch": scope.trading_epoch_id,
        "strategy": strategy, "trade_date": trading_date.isoformat(),
        "lane_name": lane_name,
    }
    return f"KR_HIST_RECOVERY:{hashlib.sha256(json.dumps(proof, sort_keys=True).encode()).hexdigest()}"


def choose_historical_lane(
    *, engine: Any, kis: Any, env: str,
    strategy: str, trading_date: date, lane_name: str = "AM",
) -> RecoveryLane:
    """Transactional claim via row FOR UPDATE, with a nonce fencing token.

    No stale CHECKING lease is silently reassigned mid-session: on a crashed
    worker we fence new BUY until CLOSE's dedicated broker recovery. This is
    deliberately conservative to avoid duplicate historical economic writes.
    """
    if lane_name not in {"AM", "CLOSE"}:
        return RecoveryLane("CURRENT_ONLY_BLOCK", reason="UNKNOWN_RECOVERY_LANE")
    if not lane_enabled(env):
        return RecoveryLane("LEGACY", reason="NOT_ACTIVATED")
    try:
        scope = resolve_kr_recovery_scope(engine=engine, env=env, kis=kis)
        if scope is None or not scope.account_key or not scope.trading_epoch_id:
            return RecoveryLane("CURRENT_ONLY_BLOCK", reason="EPOCH_SCOPE_UNPROVEN")
        if engine.dialect.name != "postgresql":
            return RecoveryLane("CURRENT_ONLY_BLOCK", reason="NO_POSTGRES_ADVISORY_PROOF")
        key = _key(scope=scope, strategy=strategy, trading_date=trading_date, lane_name=lane_name)
        table = schema_for_engine(engine).job_checkpoints
        with engine.begin() as conn:
            lock_query = sa.select(table.c.payload).where(table.c.job_key == key).with_for_update()
            # Existing checkpoint already has a durable row. Lock it before
            # considering bootstrap; never issue a redundant INSERT in the
            # current-only hot path. Missing rows retain the atomic ON
            # CONFLICT claim race and are locked again after insertion.
            lock_first = os.getenv("KR_HIST_RECOVERY_LOCK_FIRST_ENABLED", "1") == "1"
            row = conn.execute(lock_query).first() if lock_first else None
            if row is None:
                conn.execute(pg_insert(table).values(
                    job_key=key,
                    updated_ts=datetime.now(timezone.utc),
                    payload={"status": "PENDING", "version": VERSION},
                ).on_conflict_do_nothing(index_elements=["job_key"]))
                row = conn.execute(lock_query).one()
            data = dict(row[0] or {})
            status = str(data.get("status") or "")
            if data.get("version") != VERSION or status not in {
                "PENDING", "CHECKING", "COMPLETE", "UNRESOLVED",
            }:
                return RecoveryLane("CURRENT_ONLY_BLOCK", key, reason="INVALID_JOURNAL_STATE")
            if status == "COMPLETE":
                if data.get("verified") is True and data.get("broker_reconcile_ok") is True:
                    return RecoveryLane("CURRENT_ONLY", key, reason="FULL_RECOVERY_DURABLY_PROVEN")
                return RecoveryLane("CURRENT_ONLY_BLOCK", key, reason="COMPLETION_PROOF_INVALID")
            if status in {"CHECKING", "UNRESOLVED"}:
                # One AM/CLOSE attempt only. A failed old execution remains
                # visible in the journal, never replays on every trading tick.
                # Today's independent orders still require fresh broker and
                # exact-order duplicate proofs; the old order stays fenced.
                return RecoveryLane("CURRENT_ONLY", key, reason="HISTORICAL_" + status)
            # A single claimant moves PENDING -> CHECKING atomically.
            nonce = str(uuid4())
            conn.execute(
                sa.update(table).where(table.c.job_key == key).values(
                    updated_ts=datetime.now(timezone.utc),
                    payload={
                        "status": "CHECKING", "version": VERSION,
                        "fencing_token": nonce,
                        "trade_date": trading_date.isoformat(),
                        "lane_name": lane_name,
                        "trading_epoch_id": scope.trading_epoch_id,
                        "account_sha256": hashlib.sha256(scope.account_key.encode()).hexdigest(),
                    },
                )
            )
        return RecoveryLane("FULL", key, nonce, "FIRST_BROKER_RECOVERY")
    except Exception as exc:
        # Error reading/writing journal cannot authorize skipping recovery.
        logger.error(
            "[KR_HIST_RECOVERY][JOURNAL_FAIL] type=%s action=CURRENT_ONLY_BLOCK_NO_RETRY",
            type(exc).__name__, exc_info=True,
        )
        return RecoveryLane("CURRENT_ONLY_BLOCK", reason="JOURNAL_UNAVAILABLE")



def current_tick_reconcile_buy_block_reason(
    *, lane: RecoveryLane, result: dict | None, durable_record_ok: bool,
) -> str | None:
    """Expose the first failing proof, preserving existing short-circuit order.

    This is diagnostic only: no DB/KIS calls and no inferred cause from a
    generic timeout/status. The old boolean gate is backed by this same
    function, so diagnostics cannot diverge from authorization.
    """
    historical_debt_recorded = bool(
        lane.mode == "FULL"
        and isinstance(result, dict)
        and result.get("historical_debt_only_recorded") is True
    )
    if lane.mode not in {"FULL", "CURRENT_ONLY"}:
        return "RECOVERY_LANE_NOT_AUTHORIZED"
    if not (durable_record_ok is True or historical_debt_recorded):
        return "DURABLE_HISTORICAL_PROOF_MISSING"
    if not isinstance(result, dict):
        return "RECONCILE_RESULT_MISSING"
    if result.get("ok") is not True:
        return "RECONCILE_NOT_OK"
    if result.get("degraded"):
        return "RECONCILE_DEGRADED"
    if broker_reconcile_guard_blocks(result):
        return "BROKER_RECONCILE_GUARD"
    if result.get("unresolved_broker_activity"):
        return "CURRENT_BROKER_ACTIVITY_UNRESOLVED"
    if result.get("frozen_contract_invariant_violations") != 0:
        return "FROZEN_CONTRACT_PROOF_MISSING_OR_VIOLATED"
    if result.get("historical_recovery_executed") is not lane.historical_recovery:
        return "HISTORICAL_EXECUTION_MODE_MISMATCH"
    if not (
        result.get("current_only_fresh_broker_proven") is True
        or lane.mode == "FULL" and durable_record_ok is True
    ):
        return "FRESH_CURRENT_BROKER_PROOF_MISSING"
    return None


def current_tick_reconcile_proves_buy_safe(
    *, lane: RecoveryLane, result: dict | None, durable_record_ok: bool,
) -> bool:
    """A historical COMPLETE marker is never a current-tick BUY permit."""
    return current_tick_reconcile_buy_block_reason(
        lane=lane, result=result, durable_record_ok=durable_record_ok,
    ) is None


_DATE_COUNT_FIELDS = (
    "unresolved_execution_actions",
    "unresolved_source_date_current",
    "unresolved_source_date_prior",
    "unresolved_source_date_other_or_unknown",
)


def _exact_count(value):
    # JSON boolean, fractional float, numeric-string and absent evidence
    # are not an exact count. Never coerce unknown into a proven zero.
    return value if type(value) is int and value >= 0 else None


def _date_partition(health):
    values = [_exact_count(health.get(key)) for key in _DATE_COUNT_FIELDS]
    if health.get("available") is not True:
        state = "UNAVAILABLE"
    elif any(value is None for value in values):
        state = "MALFORMED_OR_MISSING"
    elif values[0] != sum(values[1:]):
        state = "COUNT_MISMATCH"
    else:
        state = "VERIFIED"
    valid = state == "VERIFIED"
    return state, dict(zip(("total", "current", "prior", "other_or_unknown"),
                           values if valid else (None,) * 4))


def _proof_state(value):
    return "PROVEN" if value is True else "UNPROVEN" if value is False else "UNKNOWN"


def _recovery_reason_partition(result, *, close_checks=None):
    """Only fixed codes and exact aggregate counts cross the journal boundary.

    Current claim/open-order evidence, historical debt and subsequent priced
    SELL audit are distinct. No raw exception, account, symbol or broker ID.
    """
    health = result.get("execution_claim_health")
    health = health if isinstance(health, dict) else {}
    state, counts = _date_partition(health)
    broker = result.get("broker_activity_evidence")
    broker = broker if isinstance(broker, dict) else {}
    read_state = broker.get("open_orders_state")
    if not isinstance(read_state, str) or read_state not in {"COMPLETE", "UNAVAILABLE", "SCOPE_UNVERIFIED"}:
        read_state = "UNKNOWN"
    ack = _exact_count(broker.get("unresolved_ack_count")) if read_state == "COMPLETE" else None
    unproven_owner = _exact_count(broker.get("unproven_owner_count")) if read_state == "COMPLETE" else None
    owner_conflict = _exact_count(broker.get("ownership_conflict_count")) if read_state == "COMPLETE" else None
    conflict_count = _exact_count(health.get("execution_claim_conflicts")) if health.get("available") is True else None
    contract_count = _exact_count(result.get("frozen_contract_invariant_violations"))
    fresh_balance = ("UNPROVEN" if result.get("holdings_error")
                     else _proof_state(result.get("current_only_fresh_broker_proven")))
    activity_state = _proof_state(result.get("unresolved_broker_activity"))
    reasons = []
    if state != "VERIFIED":
        reasons.append("CLAIM_DATE_PARTITION_" + state)
    else:
        for field, code in (
            ("current", "CURRENT_CLAIMS_UNRESOLVED"),
            ("prior", "HISTORICAL_DEBT_UNRESOLVED"),
            ("other_or_unknown", "CLAIM_ORIGIN_UNKNOWN"),
        ):
            if counts[field]:
                reasons.append(code)
    if result.get("ok") is not True:
        reasons.append("RECONCILE_CALL_NOT_PROVEN")
    if result.get("degraded"):
        reasons.append("RECONCILE_DEGRADED")
    if result.get("historical_recovery_executed") is not True:
        reasons.append("HISTORICAL_EXECUTION_UNPROVEN")
    if fresh_balance != "PROVEN" or result.get("holdings_error"):
        reasons.append("FRESH_BALANCE_UNPROVEN")
    if activity_state == "PROVEN":
        reasons.append("CURRENT_BROKER_ACTIVITY_BLOCKS")
    elif activity_state == "UNKNOWN":
        reasons.append("CURRENT_BROKER_ACTIVITY_UNVERIFIED")
    if ack:
        reasons.append("CURRENT_UNRESOLVED_ACK_RECORDED")
    if read_state != "COMPLETE":
        reasons.append("CURRENT_OPEN_ORDER_PROOF_" + read_state)
    if read_state == "COMPLETE" and (unproven_owner is None or owner_conflict is None):
        reasons.append("OWNERSHIP_PROOF_UNAVAILABLE")
    if owner_conflict:
        reasons.append("OWNERSHIP_CONFLICT_RECORDED")
    if unproven_owner:
        reasons.append("OWNERSHIP_UNPROVEN")
    if health.get("error") == "execution_claim_scope_unavailable":
        reasons.append("CLAIM_SCOPE_UNAVAILABLE")
    if conflict_count:
        # A claim conflict is not necessarily an ownership mismatch.
        reasons.append("CLAIM_CONFLICT_RECORDED")
    if contract_count is None:
        reasons.append("FROZEN_CONTRACT_PROOF_UNAVAILABLE")
    elif contract_count:
        reasons.append("FROZEN_CONTRACT_INVARIANT_VIOLATED")
    if broker_reconcile_guard_blocks(result):
        reasons.append("BROKER_RECONCILE_GUARD")
    checks = {}
    if isinstance(close_checks, dict):
        for field in ("reconcile_ok", "close_stale_ok"):
            checks[field] = _proof_state(close_checks.get(field))
            if checks[field] != "PROVEN":
                reasons.append("CLOSE_" + field.upper() + "_UNPROVEN")
    return {
        "version": "kr_historical_recovery_reason_partition_v1",
        "claim_date_partition_state": state, "unresolved_claims": counts,
        "fresh_current_balance": fresh_balance,
        "current_broker_activity": (
            "BLOCKING_OR_UNVERIFIED" if activity_state == "PROVEN"
            else "NO_BLOCK_REPORTED" if activity_state == "UNPROVEN" else "UNKNOWN"
        ),
        "open_orders_state": read_state, "unresolved_ack_count": ack,
        "unproven_owner_count": unproven_owner,
        "ownership_conflict_count": owner_conflict,
        "execution_claim_conflicts": conflict_count,
        "frozen_contract_invariant_violations": contract_count,
        "close_checks": checks, "reason_codes": reasons,
    }


def record_historical_result(
    *, engine: Any, lane: RecoveryLane, result: dict | None, close_checks: dict | None = None,
) -> bool:
    """Persist terminal state and reason evidence only for the exact token."""
    if lane.mode != "FULL":
        return lane.mode == "CURRENT_ONLY"
    if not lane.job_key or not lane.fencing_token:
        logger.error("[KR_HIST_RECOVERY][FENCE_MISSING] reason=TOKEN_OR_KEY_MISSING action=BLOCK_BUY")
        return False
    safe_result = result if isinstance(result, dict) else {}
    diagnostics = _recovery_reason_partition(safe_result, close_checks=close_checks)
    counts = diagnostics["unresolved_claims"]
    dated = diagnostics["claim_date_partition_state"] == "VERIFIED"
    history_debt_only = bool(
        dated and counts["prior"] > 0
        and counts["current"] == 0
        and counts["other_or_unknown"] == 0
        and isinstance(result, dict)
        and result.get("ok") is True and not result.get("degraded")
        and result.get("historical_recovery_executed") is True
        and result.get("current_only_fresh_broker_proven") is True
        and diagnostics["frozen_contract_invariant_violations"] == 0
        and not result.get("unresolved_broker_activity")
        and not result.get("holdings_error")
        and not broker_reconcile_guard_blocks(result)
    )
    success = bool(
        dated and counts["prior"] == 0
        and counts["current"] == 0
        and counts["other_or_unknown"] == 0
        and isinstance(result, dict) and result.get("ok") is True
        and not result.get("degraded")
        and diagnostics["frozen_contract_invariant_violations"] == 0
        # A successfully repaired historical position is still a successful
        # FULL recovery. The parity fastpath is an optimization, not the
        # completion criterion: it can be false precisely when work was done.
        and result.get("historical_recovery_executed") is True
        and not result.get("unresolved_broker_activity")
        and not result.get("holdings_error")
        and not broker_reconcile_guard_blocks(result)
    )
    # Diagnostics are observational except malformed numeric/date evidence
    # remains unproven (never a synthetic zero). Valid existing completion
    # and prior-only BUY fencing decisions are unchanged.
    try:
        table = schema_for_engine(engine).job_checkpoints
        with engine.begin() as conn:
            original = conn.execute(
                sa.select(table.c.payload)
                .where(table.c.job_key == lane.job_key).with_for_update()
            ).scalar_one_or_none()
            current = dict(original or {})
            if (current.get("status") != "CHECKING"
                    or current.get("fencing_token") != lane.fencing_token):
                logger.error("[KR_HIST_RECOVERY][FENCE_MISMATCH] reason=TOKEN_OR_STATUS_MISMATCH action=BLOCK_BUY")
                return False
            current.update({
                "status": "COMPLETE" if success else "UNRESOLVED",
                "verified": bool(success), "broker_reconcile_ok": bool(success),
                "finished_at": datetime.now(timezone.utc).isoformat(),
                "failed_reason": (
                    "" if success else (diagnostics["reason_codes"][0]
                                        if diagnostics["reason_codes"] else "FULL_RECOVERY_UNVERIFIED")
                ),
                "recovery_reason_partition": {**diagnostics, "token_guard": "MATCHED"},
            })
            conn.execute(sa.update(table).where(table.c.job_key == lane.job_key).values(
                updated_ts=datetime.now(timezone.utc), payload=current,
            ))
        # The marker is issued only AFTER the DB transaction committed.
        # A failed journal write must not authorize BUY based on an in-memory
        # inference. Failed historical economics remain unresolved.
        if isinstance(result, dict):
            result["historical_debt_only_recorded"] = bool(
                history_debt_only and not success
            )
        logger.info("[KR_HIST_RECOVERY][RESULT] state=%s evidence=%s",
                    current["status"], json.dumps(current["recovery_reason_partition"], sort_keys=True))
        return success
    except Exception as exc:
        logger.error(
            "[KR_HIST_RECOVERY][WRITE_FAIL] type=%s action=BLOCK_BUY",
            type(exc).__name__, exc_info=True,
        )
        return False
