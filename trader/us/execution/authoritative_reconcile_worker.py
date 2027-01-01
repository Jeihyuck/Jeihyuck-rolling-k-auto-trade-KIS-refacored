"""Stage4 practice-only authoritative broker reconciliation process.

Owns current-day replay, broker fills persistence and ACK reconciliation while
the main trading tick is in WORKER mode. Its account-wide PostgreSQL advisory
lock excludes a second Stage4 writer; runner-side startup readiness and SQL
health fencing must be checked before a trading tick trusts its evidence.
No BUY, SELL, cancel, replace, or broker submit call occurs in this module.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import signal
import time
import uuid
from datetime import datetime, timezone
from typing import Any

from sqlalchemy import text

logger=logging.getLogger(__name__)
_STOP=False
_RECOVERY_CURSOR=0
_DEFERRED_PHASE_CURSOR=0
_STAGE4_FILL_MEMOS: dict[str, Any] = {}


def recover_stop_tp_conflicts_once(*, provider: Any,trade_date: str,
                                   max_candidates: int=3, current_orders_only: bool=False) -> dict:
    """Independent TP repair: original-date READ-ONLY query by default.

    Cancel requests require both the existing cancel gate and explicit
    operator authorization. A local OPEN row is NEVER actionable proof.
    """
    global _RECOVERY_CURSOR
    from trader.us.protective_stop_obligation import load_pending_stop_obligations
    from trader.us.execution.protective_stop_recovery_worker import recovery_candidates
    from trader.us.protective_tp_recovery import request_protective_tp_cancel
    debts=load_pending_stop_obligations(env="practice")
    candidates=recovery_candidates(debts)
    if not candidates:
        return {"checked":0,"total":0,"cancel_authorized":False}
    limit=min(4,max(1,int(max_candidates)))
    selected=[
        candidates[(_RECOVERY_CURSOR+j)%len(candidates)]
        for j in range(min(limit,len(candidates)))
    ]
    _RECOVERY_CURSOR=(_RECOVERY_CURSOR+len(selected))%len(candidates)
    cancel_authorized=(
        os.getenv("US_PROTECTIVE_TP_CANCEL_RECOVERY_ENABLED","0")=="1"
        and os.getenv("US_STOP_RECOVERY_AUTHORIZED","0")=="1"
    )
    class _NoOrderSubmit:
        def cancel_us_order(self,**kwargs):
            raise RuntimeError("US_STAGE4_READ_ONLY_CANCEL_NOT_AUTHORIZED")
    # For non-authorized runs, the cancel reservation cannot be acquired;
    # terminal historical orders can still be authoritatively reconciled.
    results=request_protective_tp_cancel(
        intents=selected,provider=provider,
        kis_client=provider._get_client() if cancel_authorized else _NoOrderSubmit(),
        trade_date=trade_date,env="practice",
        current_orders_only=current_orders_only,
        **({} if cancel_authorized else {
            "reserve":lambda order:False,
            "read_only_terminal_reconcile":True,
        }),
    )
    return {"checked":len(selected),"total":len(candidates),
            "cancel_authorized":cancel_authorized,
            "statuses":[str(x.get("status") or "") for x in results]}




def _stop(_signum,_frame):
    global _STOP
    _STOP=True


def advisory_key(scope: dict) -> int:
    payload="stage4:writer:"+str(scope["env"])+":"+str(scope["account_id"])
    raw=int.from_bytes(hashlib.sha256(payload.encode()).digest()[:8],"big")
    return raw-(1<<64) if raw>=(1<<63) else raw


def stage4_process_start_ticks(pid: int) -> str:
    """Read Linux process birth identity; PID alone may be reused after a crash."""
    if int(pid) <= 0:
        raise RuntimeError("US_STAGE4_WORKER_PROCESS_DEAD")
    try:
        with open(f"/proc/{int(pid)}/stat", encoding="utf-8") as fh:
            stat = fh.read()
        # The command in (...) can contain spaces/parentheses; split AFTER
        # the final ')'. Linux /proc stat field 22 is offset 19 from state.
        rest = stat.rsplit(") ", 1)[1].split()
        if len(rest) <= 19 or rest[0] in {"Z", "X", "x"}:
            raise RuntimeError("US_STAGE4_WORKER_PROCESS_DEAD")
        return rest[19]
    except (OSError, ValueError, IndexError) as exc:
        raise RuntimeError("US_STAGE4_WORKER_PROCESS_DEAD") from exc


def assert_stage4_worker_process_alive() -> None:
    """Fail closed in a Tick child *and* at the KIS pre-HTTP boundary.

    The parent pins the exact PID+birth timestamp before Tick spawning.
    This check does not trust the forked child's inherited ALIVE=1 flag.
    """
    if os.getenv("US_RECONCILE_WORKER_MODE") != "WORKER":
        return
    if os.getenv("US_STAGE4_PROCESS_PROOF_REQUIRED") != "1":
        # Backward-compatible standalone tests/non-session evidence readers.
        return
    try:
        pid = int(os.environ["US_STAGE4_WORKER_PID"])
        expected = os.environ["US_STAGE4_WORKER_START_TICKS"]
    except (KeyError, ValueError) as exc:
        raise RuntimeError("US_STAGE4_WORKER_PROCESS_IDENTITY_MISSING") from exc
    if not expected or stage4_process_start_ticks(pid) != expected:
        raise RuntimeError("US_STAGE4_WORKER_PROCESS_DEAD")


# Diagnostic only: never authorizes orders or extends READY evidence.
import contextvars
_stage4_cycle_id = contextvars.ContextVar("us_stage4_cycle_id", default="unassigned")


def _read_current_practice_worker_health(engine, *, account_key: str) -> dict | None:
    """One fresh account/active-generation/health read, never a cached proof."""
    from sqlalchemy import inspect
    from trader.db.trading_epoch import TradingEpochError
    from trader.db.engine import (
        _is_connection_poison_error, _is_runner_tick_timeout, dispose_engine_safely,
    )
    fingerprint=hashlib.sha256(account_key.encode("utf-8")).hexdigest()
    try:
        with engine.connect() as conn:
            # Keep the existing strict epoch schema error. The actual epoch
            # lookup and health row now share the same PostgreSQL snapshot.
            if not inspect(conn).has_table("trading_epochs"):
                raise TradingEpochError(
                    "ACTIVE_TRADING_EPOCH_TABLE_MISSING"
                )
            row=conn.execute(text("""
                WITH active AS MATERIALIZED (
                    SELECT trading_epoch_id FROM trading_epochs
                    WHERE env='practice' AND account_id=:raw_account AND status='ACTIVE'
                    ORDER BY started_at DESC, created_at DESC LIMIT 2
                ), current_epoch AS (
                    SELECT COUNT(*) AS active_count, MIN(trading_epoch_id) AS epoch
                    FROM active
                )
                SELECT current_epoch.active_count, current_epoch.epoch AS proof_epoch,
                       h.evidence_at,h.worker_state,
                       h.reconcile_status,h.replay_status,h.pending_count,
                       h.unresolved_count,h.filled_rows,h.writer_generation
                FROM current_epoch
                LEFT JOIN us_stage4_reconcile_health AS h
                  ON current_epoch.active_count=1 AND h.env='practice'
                 AND h.account_fingerprint=:fingerprint
                 AND h.trading_epoch_id=current_epoch.epoch
            """),{"raw_account":account_key,"fingerprint":fingerprint}).mappings().one()
    except Exception as exc:
        # Same poisoned-connection handling as the standalone strict epoch
        # lookup. A database failure is never a reason to reuse old health.
        if _is_connection_poison_error(exc) or _is_runner_tick_timeout(exc):
            dispose_engine_safely(engine, reason=f"stage4_health:{type(exc).__name__}")
        raise
    result=dict(row)
    count=result.pop("active_count")
    if count!=1:
        raise TradingEpochError(
            "ACTIVE_TRADING_EPOCH_MISSING" if count==0
            else "ACTIVE_TRADING_EPOCH_MULTIPLE_ACTIVE"
        )
    if result.get("worker_state") is None:
        return None
    result["proof_account_fingerprint"] = fingerprint
    return result


def read_worker_health(*, env: str="practice", max_age_seconds: float=30.,
                       include_scope: bool=False) -> dict:
    """Fail closed on stale, wrong-account, wrong-epoch or unready writer."""
    from trader.us.db.repos import _get_engine_or_none, _us_execution_claim_scope
    # Only the native, process-proven US practice worker has strict account
    # generation enforcement. Keep standalone/legacy/offline adapters intact.
    exact_native = (
        str(os.getenv("WSL_RUN_MARKET") or "").upper()=="US"
        and os.getenv("KIS_ENV")=="practice"
        and os.getenv("US_RECONCILE_WORKER_MODE")=="WORKER"
        and os.getenv("US_STAGE4_PROCESS_PROOF_REQUIRED")=="1"
        and env=="practice"
    )
    if exact_native:
        from trader.account_state import get_account_key, resolve_env_name
        account_env=resolve_env_name()
        if account_env!="practice":
            raise RuntimeError("US_STAGE4_WRITER_PRACTICE_ONLY")
        engine=_get_engine_or_none()
        if engine is None:
            raise RuntimeError("US_STAGE4_WRITER_DATABASE_UNAVAILABLE")
        if getattr(getattr(engine,"dialect",None),"name",None)=="postgresql":
            assert_stage4_worker_process_alive()
            row=_read_current_practice_worker_health(
                engine,account_key=get_account_key(env=account_env))
        else:
            exact_native=False
    if not exact_native:
        scope=_us_execution_claim_scope()
        assert_stage4_worker_process_alive()
        if env!="practice" or scope.get("env")!="practice":
            raise RuntimeError("US_STAGE4_WRITER_PRACTICE_ONLY")
        engine=_get_engine_or_none()
        if engine is None:
            raise RuntimeError("US_STAGE4_WRITER_DATABASE_UNAVAILABLE")
        with engine.connect() as conn:
            row=conn.execute(text("""
                SELECT evidence_at,worker_state,reconcile_status,replay_status,
                       pending_count,unresolved_count,filled_rows,writer_generation
                FROM us_stage4_reconcile_health
                WHERE env=:env AND account_fingerprint=:account AND trading_epoch_id=:epoch
            """),{"env":scope["env"],"account":scope["account_id"],
                  "epoch":scope["trading_epoch_id"]}).mappings().first()
    if os.getenv("US_STAGE4_WORKER_ALIVE") == "0":
        raise RuntimeError("US_STAGE4_WORKER_PROCESS_DEAD")
    if not row or str(row["worker_state"])!="READY":
        raise RuntimeError("US_STAGE4_WRITER_NOT_READY")
    expected_generation=os.getenv("US_STAGE4_EXPECTED_GENERATION")
    if os.getenv("US_RECONCILE_WORKER_MODE")=="WORKER":
        if (os.getenv("US_STAGE4_WRITER_AUTHORIZED")!="1"
                or os.getenv("US_PROTECTIVE_STOP_LEDGER_MODE")!="ENFORCE"):
            raise RuntimeError("US_STAGE4_WRITER_POLICY_NOT_ARMED")
    if (os.getenv("US_RECONCILE_WORKER_MODE")=="WORKER"
            and not expected_generation):
        raise RuntimeError("US_STAGE4_WORKER_GENERATION_NOT_CONFIGURED")
    # PostgreSQL UUID columns render with hyphens; older session runners
    # supplied UUID.hex without them. Compare UUID identity, not formatting.
    # Malformed or missing DB evidence must fail closed.
    if expected_generation:
        try:
            matches = uuid.UUID(str(row["writer_generation"])) == uuid.UUID(str(expected_generation))
        except (ValueError, TypeError, AttributeError):
            matches = False
        if not matches:
            raise RuntimeError("US_STAGE4_WRITER_GENERATION_MISMATCH")
    at=row.get("evidence_at")
    if not isinstance(at,datetime) or at.tzinfo is None:
        raise RuntimeError("US_STAGE4_WRITER_TIMESTAMP_UNVERIFIED")
    lag=(datetime.now(timezone.utc)-at).total_seconds()
    if lag<0 or lag>max_age_seconds:
        raise RuntimeError("US_STAGE4_WRITER_STALE")
    # The worker may die during the DB query; check the real PID again.
    assert_stage4_worker_process_alive()
    result = dict(row)
    proof_epoch = result.pop("proof_epoch", None)
    proof_account = result.pop("proof_account_fingerprint", None)
    if include_scope:
        # Only the exact process-proven native PostgreSQL path has the
        # current unique epoch and writer evidence in one snapshot. The
        # returned scope is for immediate preclaim reservation construction,
        # NOT reusable authority at the later native HTTP boundaries.
        if not exact_native or not proof_epoch or not proof_account:
            raise RuntimeError("US_STAGE4_WRITER_SCOPED_PROOF_UNAVAILABLE")
        result["reservation_scope"] = {
            "env": "practice", "account_id": proof_account,
            "trading_epoch_id": str(proof_epoch), "market": "US",
        }
    return result




def confirm_stage4_health_row_absent(*, expected_generation: str,
                                     env: str = "practice") -> bool:
    """Allow fresh writer after OS reaping when predecessor died before READY.

    An existing row (even STOPPED) or a DB error is NOT proof of absence.
    Call only *after* the old subprocess has been reaped and could not be
    generation-marked STOPPED. Never clears existing health evidence.
    """
    from trader.us.db.repos import _get_engine_or_none, _us_execution_claim_scope
    scope = _us_execution_claim_scope()
    if env != "practice" or scope.get("env") != env:
        raise RuntimeError("US_STAGE4_RESTART_PRACTICE_ONLY")
    try:
        uuid.UUID(str(expected_generation))
    except (TypeError, ValueError) as exc:
        raise RuntimeError("US_STAGE4_RESTART_GENERATION_UNVERIFIED") from exc
    engine = _get_engine_or_none()
    if engine is None:
        raise RuntimeError("US_STAGE4_RESTART_DATABASE_UNAVAILABLE")
    with engine.connect() as conn:
        row = conn.execute(text("""
            SELECT writer_generation FROM us_stage4_reconcile_health
             WHERE env=:env AND account_fingerprint=:account
               AND trading_epoch_id=:epoch
        """), {"env":scope["env"], "account":scope["account_id"],
               "epoch":scope["trading_epoch_id"]}).mappings().first()
    return row is None


def mark_stopped_after_confirmed_exit(*, expected_generation: str, env: str = "practice") -> bool:
    """Mark only this account/epoch/generation STOPPED after the OS reaps its writer.

    A different/new writer is never modified. This is process-liveness evidence,
    not a statement that any broker order was filled, cancelled, or reconciled.
    """
    from trader.us.db.repos import _get_engine_or_none, _us_execution_claim_scope

    scope = _us_execution_claim_scope()
    if env != "practice" or scope.get("env") != "practice":
        raise RuntimeError("US_STAGE4_WRITER_PRACTICE_ONLY")
    if not scope.get("account_id") or not scope.get("trading_epoch_id"):
        raise RuntimeError("US_STAGE4_WRITER_SCOPE_UNVERIFIED")
    try:
        generation = str(uuid.UUID(str(expected_generation)))
    except (TypeError, ValueError, AttributeError) as exc:
        raise RuntimeError("US_STAGE4_WORKER_GENERATION_NOT_CONFIGURED") from exc
    engine = _get_engine_or_none()
    if engine is None:
        raise RuntimeError("US_STAGE4_WRITER_DATABASE_UNAVAILABLE")
    with engine.begin() as conn:
        updated = conn.execute(text("""
            UPDATE us_stage4_reconcile_health
            SET worker_state='STOPPED', evidence_at=NULL, updated_at=NOW()
            WHERE env=:env AND account_fingerprint=:account
              AND trading_epoch_id=:epoch
              AND writer_generation=CAST(:generation AS uuid)
        """), {
            "env": scope["env"],
            "account": scope["account_id"],
            "epoch": scope["trading_epoch_id"],
            "generation": generation,
        })
        return updated.rowcount == 1


def read_scoped_ack_count(*, conn: Any, scope: dict, trade_date: str) -> int:
    """Read-only current-day ACK cursor for fast fill verification scheduling.

    No broker order, HTTP, or economic DB mutation. Uses the exact Stage4
    account + trading epoch; older unresolved DHR/legacy orders never wake
    unrelated current-day settlement.
    """
    if (not isinstance(scope, dict)
            or scope.get("env") != "practice"
            or not scope.get("account_id")
            or not scope.get("trading_epoch_id")
            or not trade_date):
        raise RuntimeError("US_ACK_WAKE_SCOPE_UNVERIFIED")
    row = conn.execute(text("""
        SELECT COUNT(*) FROM us_order_events
        WHERE trade_date=:td
          AND account_id=:account_id
          AND trading_epoch_id=:epoch
          AND event_type IN ('BROKER_ACK_RECEIVED','BROKER_ACK_RECOVERED',
                             'DB_ACK_PERSISTED')
    """), {
        "td": trade_date,
        "account_id": scope["account_id"],
        "epoch": scope["trading_epoch_id"],
    }).scalar_one()
    return int(row)


def ack_count_changed_for_fill_priority(*, previous: int, current: int) -> bool:
    """A new current-day ACK creates an earlier fill-read opportunity.

    Never interpret an ACK as a fill or release a reservation. The same
    Stage4 singleton subsequently executes the normal authoritative GET
    and the existing atomic PostgreSQL settlement.
    """
    return int(current) > int(previous)


def run_reconcile_once(*, provider: Any, trade_date: str,
                       session_run_id: str, writer_generation: str,
                       conn: Any, scope: dict,
                       historical_provider: Any | None = None,
                       prefetched_fills: dict | None = None) -> dict:
    """One serial authoritative reconciliation cycle, no order submissions."""
    from trader.us.execution.fills import get_fills_today
    from trader.us.db.repos import save_fills_with_result
    from trader.us.execution.order_journal import replay_order_journal
    from trader.us.execution.reconcile import reconcile_ack_orders_with_balance
    from trader.us.execution.stage4_phase_latency import Stage4PhaseTimer
    phase = Stage4PhaseTimer()
    fill_receipt_commit_metrics = None
    # P14/P18: drain independently collected, broker-authenticated cumulative
    # execution proof FIRST.  This is still the SAME singleton Stage4 economic
    # writer and SAME atomic PostgreSQL save_fills_with_result().  A reader
    # process NEVER mutates us_orders/us_fills/claims/positions.  If there is
    # an inbox failure, retain the proof and use the ordinary KIS query below;
    # neither ACK nor a local SQLite row alone authorizes a fill.
    try:
        from trader.us.execution.fill_evidence_inbox import (
            connect_inbox, drain_verified_snapshots, identity_key, inbox_path,
        )
        inbox_key = identity_key(
            env=scope["env"], account_id=scope["account_id"],
            epoch_id=scope["trading_epoch_id"], trade_date=trade_date,
        )
        pending_path = inbox_path(
            env=scope["env"], account_id=scope["account_id"],
            epoch_id=scope["trading_epoch_id"], trade_date=trade_date,
        )
        if pending_path.is_file():
            from contextlib import closing
            with closing(connect_inbox(pending_path)) as inbox:
                from trader.us.db.repos import save_fills_with_result as _settle_inbox
                evidence_result = drain_verified_snapshots(
                    inbox, scope_key=inbox_key,
                    persist=lambda rows: _settle_inbox(rows, trade_date=trade_date),
                )
            logger.info(
                "[US_STAGE4][FILL_EVIDENCE_DRAIN] status=%s committed=%s "
                "remaining=%s receipt_to_commit=%s writer=SINGLE_STAGE4",
                evidence_result["status"], evidence_result["settled"],
                evidence_result["remaining"],
                evidence_result.get("receipt_to_commit"),
            )
    except Exception as _inbox_exc:
        # The fallback KIS GET and its own authoritative PG reconciliation
        # remain available; never mark inbox evidence as committed on failure.
        logger.warning(
            "[US_STAGE4][FILL_EVIDENCE_PENDING] type=%s "
            "fallback=AUTHORITATIVE_CURRENT_DAY_GET",
            type(_inbox_exc).__name__,
        )
    phase.mark("independent_fill_evidence_settlement")
    # The Stage4 worker can fetch current KIS fills BEFORE latching original
    # historical evidence. The read-only GET cannot mutate DB, so it does
    # not consume the historical snapshot's strict 15s replay/READY budget.
    fills=(prefetched_fills if prefetched_fills is not None
           else get_fills_today(provider=provider,signal_only=False,trade_date=trade_date))
    phase.mark("kis_fill_fetch")
    logger.info("[US_STAGE4][CYCLE_BROKER_EVIDENCE] cycle_id=%s observed_at_utc=%s status=%s", _stage4_cycle_id.get(), datetime.now(timezone.utc).isoformat(), fills.get("status"))
    if fills.get("status")!="OK":
        raise RuntimeError("US_STAGE4_KIS_FILLS_UNVERIFIED")
    # Every cycle still fetches current authoritative KIS evidence. Skip only
    # identical, *previously persisted* cumulative fills for a bounded period.
    # This removes the repeated 18-22s DB write observed on 2026-10-27.
    # Changed quantity/price, failed save or worker restart always requires
    # original persistence. TTL triggers either a fresh exact DB witness
    # verification or the original full persistence path.
    from trader.us.execution.stage4_fill_memo import (
        VerifiedFillPersistenceMemo, fills_digest,
    )
    memo = _STAGE4_FILL_MEMOS.setdefault(trade_date, VerifiedFillPersistenceMemo())
    owner_changed = memo.bind_owner((scope.get("env"), scope.get("account_id"),
                                     scope.get("trading_epoch_id"), writer_generation))
    broker_fills = fills.get("fills") or []
    # Always read native KIS evidence above. The scoped terminal witness only
    # replaces an identical full receipt write after a fresh database read of
    # the SAME exact committed economics, claim history, stage and outbox.
    # There is no extension of the age of the previous actual DB commit.
    from trader.us.execution.stage4_terminal_fill_witness import (
        capture_terminal_receipts, match_capture, native_identity, verify_current_receipts,
    )
    witness_enabled = (scope.get("env") == "practice" and scope.get("market") == "US"
                       and os.getenv("US_STAGE4_TERMINAL_RECEIPT_WITNESS", "1") == "1")
    from trader.us.execution.stage4_non_tp_fill_witness import (NonTpTerminalScope, enabled as non_tp_enabled, secondary_required_indices)
    generic_enabled = witness_enabled and non_tp_enabled()
    broker_digest = fills_digest(broker_fills)
    reason = ("GENERATION_CHANGED" if owner_changed else
              memo.persist_reason(broker_fills, broker_digest))
    prior_witness = tuple(w for w in memo.terminal_witnesses
                          if generic_enabled or not isinstance(w.scope, NonTpTerminalScope)) if witness_enabled else ()
    prior_proved = verify_current_receipts(
        prior_witness, broker_fills, trade_date=trade_date, scope=scope,
    ) if prior_witness else {}
    stage_rows = [row for index,row in enumerate(broker_fills) if index not in prior_proved]
    if prior_proved:
        # This is current fresh verification, not a newly committed fill.
        logger.info("[US_STAGE4][FILL_REVALIDATED_NO_WRITE] cycle_id=%s count=%d reason=%s generation=%s actual_changed_rows=0",
                    _stage4_cycle_id.get(), len(prior_proved), reason, writer_generation)
    lost_proof = bool(prior_witness and len(prior_proved) != len(prior_witness))
    if (stage_rows or not broker_fills) and (lost_proof or reason != "BOUNDED_MEMO_HIT"):
        # Only changed, unverified or uncleared receipts use the original
        # atomic writer. Every other current receipt has fresh exact proof.
        # On a changed/lost proof, all uncovered rows are written so the
        # old bounded memo age for non-witness rows can never be extended.
        receipt_copy = []
        if witness_enabled and len(broker_fills) <= 64:
            from copy import deepcopy
            if any(native_identity(row, trade_date, allow_secondary=generic_enabled) is not None for row in stage_rows):
                receipt_copy = deepcopy(stage_rows)
        persist_started = time.monotonic()
        try:
            with capture_terminal_receipts(bool(receipt_copy)) as captured:
                save = save_fills_with_result(stage_rows, trade_date=trade_date)
        except Exception:
            memo.invalidate()
            logger.warning("[US_STAGE4][FILL_PERSIST_FAILED] cycle_id=%s generation=%s reason=%s",
                           _stage4_cycle_id.get(), writer_generation, reason)
            raise
        memo.mark_persisted_digest(broker_digest, status=save.get("status", ""))
        if save.get("status") != "OK":
            logger.warning("[US_STAGE4][FILL_PERSIST_FAILED] cycle_id=%s generation=%s reason=%s",
                           _stage4_cycle_id.get(), writer_generation, reason)
            raise RuntimeError("US_STAGE4_FILLS_PERSIST_UNVERIFIED")
        # Retain only complete captures after the current successful save.
        # Source rows outside this subset retain legacy bounded memo behavior.
        new_witness = match_capture(captured, receipt_copy, trade_date) if receipt_copy else ()
        memo.terminal_witnesses = tuple(prior_proved.values()) + new_witness
        logger.info("[US_STAGE4][FILL_PERSIST_REASON] cycle_id=%s generation=%s reason=%s source_count=%d requested=%d confirmed=%d witness_count=%d elapsed_ms=%.1f",
                    _stage4_cycle_id.get(), writer_generation,
                    "TERMINAL_DB_WITNESS_CHANGED" if lost_proof else reason,
                    len(broker_fills), len(stage_rows), int(save.get("inserted_count") or 0),
                    len(memo.terminal_witnesses), (time.monotonic()-persist_started)*1000)
        # This timestamp is AFTER save_fills_with_result's transaction has
        # returned, not a surrogate for broker execution time.
        from trader.us.execution.stage4_phase_latency import (
            verified_fill_receive_to_commit,
        )
        fill_receipt_commit_metrics = verified_fill_receive_to_commit(
            stage_rows,
            committed_utc=datetime.now(timezone.utc).isoformat(),
        )
        logger.info(
            "[US_STAGE4][FILL_RECEIVE_COMMIT] receipt=%s "
            "broker_execution_to_commit=UNKNOWN_IF_NO_EXECUTION_PROOF",
            fill_receipt_commit_metrics,
        )
    elif stage_rows:
        logger.info("[US_STAGE4][FILL_SAVE_MEMO_HIT] count=%d verified_prior_save=1", len(stage_rows))
    phase.mark("db_fill_persist_or_memo")
    # Partial SOFT stops and trend stage acknowledgments are strategy-state
    # transitions owned by this writer when the Tick no longer writes fills.
    from trader.us.runner.trade_tick_runner import (
        _mark_trend_stages_from_records,_mark_soft_stop_stages_from_records,
    )
    # Generic economic proof never marks an open soft-stop stage DONE.
    # Closed/terminal secondary proof is independent and fresh; missing or
    # changed lifecycle keeps the original guarded projection.
    required_secondary = secondary_required_indices(prior_proved, trade_date=trade_date, scope=scope) if generic_enabled else set()
    secondary_rows = [row for index,row in enumerate(broker_fills)
                      if index not in prior_proved or index in required_secondary]
    if prior_proved:
        logger.info("[US_STAGE4][CURRENT_FILL_STAGE_REVALIDATED] cycle_id=%s count=%d action=NO_SECONDARY_STAGE",
                     _stage4_cycle_id.get(), len(prior_proved)-len(required_secondary))
        if required_secondary:
            logger.info("[US_STAGE4][NON_TP_SECONDARY_LIFECYCLE_REQUIRED] count=%d", len(required_secondary))
    if secondary_rows:
        from trader.us.db.repos import stage4_current_fill_order_projection
        # Both native stage consumers resolve the same original order; share
        # only exact, fully persisted terminal current-fill metadata within
        # this one phase. ACK, active replay and recovery still read afresh.
        with stage4_current_fill_order_projection(
            secondary_rows, trade_date=trade_date, scope=scope,
        ):
            _mark_trend_stages_from_records(
                secondary_rows,trade_date=trade_date,status="FILLED",
            )
            _mark_soft_stop_stages_from_records(
                secondary_rows,trade_date=trade_date,status="FILLED",
            )
    # Do not attribute native fill-driven TP/stop state DB work to the
    # later active-claim replay phase. The original 17s replay observation
    # may include these independent commits in pre-fix telemetry.
    phase.mark("current_fill_stage_updates")
    replay=replay_order_journal(
        trade_date,session_run_id=session_run_id,
        tick_id="stage4-"+writer_generation,
        provider=historical_provider if historical_provider is not None else provider,
        include_active_claims=True, active_claims_only=True,
        active_claim_date_scope="current",
    )
    phase.mark("active_claim_replay")
    ack=reconcile_ack_orders_with_balance(
        provider=provider,trade_date=trade_date,env="practice",
    )
    phase.mark("ack_reconcile")
    _mark_trend_stages_from_records(ack,trade_date=trade_date,status="FILLED")
    _mark_soft_stop_stages_from_records(ack,trade_date=trade_date,status="FILLED")
    phase.mark("ack_stage_updates")
    # This writer also owns previously verified account reservation cleanups;
    # the RESERVATION_ONLY child must not run in WORKER mode.
    from trader.us.execution.reservation_reconcile_worker import (
        reconcile_proven_reservations_once,
    )
    reservation=reconcile_proven_reservations_once(
        env="practice",trade_date=trade_date,
    )
    phase.mark("reservation_reconcile")
    if int(reservation.get("unresolved") or 0)>0:
        logger.warning("[US_STAGE4][RESERVATION_DEFERRED] unresolved=%s",
                       reservation.get("unresolved"))
    # A current-day replay failure is still a worker integrity failure.
    replay_status=str(replay.get("status") or "ERROR").upper()
    ack_status=str(ack.get("status") or "ERROR").upper()
    if (replay_status not in {"OK","RECOVERED","NO_ACTIVE_CLAIMS","WARN","PARTIAL","UNRESOLVED"}
            or ack_status not in {"OK","WARN"}):
        # Preserve FAILED / no READY. The previous single generic exception
        # hid whether the true blocker was historical journal replay or today's
        # KIS ACK reconciliation. Never log raw broker/account evidence here.
        logger.error(
            "[US_STAGE4][BROKER_RECOVERY_UNVERIFIED] "
            "replay_status=%s ack_status=%s replay_failed=%s "
            "replay_identity_mismatches=%s replay_unknown=%s "
            "replay_unresolved=%s ack_unresolved=%s action=FAIL_CLOSED",
            replay_status, ack_status,
            replay.get("failed_count"), replay.get("identity_mismatch_count"),
            replay.get("broker_unknown_count"), replay.get("unresolved_count"),
            ack.get("unresolved_count"),
        )
        raise RuntimeError("US_STAGE4_BROKER_RECOVERY_NOT_VERIFIED")
    metrics = phase.summary()
    logger.info(
        "[US_STAGE4][RECONCILE_PHASES] cycle_id=%s total_ms=%s phases_ms=%s",
        _stage4_cycle_id.get(),
        metrics["total_ms"], metrics["phases_ms"],
    )
    return {
        "reconcile_status":ack_status,
        "replay_status":replay_status,
        "pending_count":int(ack.get("pending_count") or 0),
        "unresolved_count":max(
            int(ack.get("unresolved_count") or 0),
            int(replay.get("unresolved_count") or 0),
        ),
        "filled_rows":len(fills.get("fills") or []),
        "fill_receipt_commit":fill_receipt_commit_metrics,
        "fill_current_db_witness_count":len(prior_proved),
        "latency":metrics,
    }


def run_deferred_recovery_once(*, provider: Any,trade_date: str,
                               historical_balance_available: bool | None = None,
                               current_orders_only: bool = False) -> dict:
    """Bound deferred stop repair to one historical phase per writer cycle.

    The previous implementation processed 3 TP candidates *and* up to 2
    settlement debts (including a fresh KIS balance and original-date orders)
    in one 10-second writer cadence, starving the next READY heartbeat.
    Preserve the same authoritative writer, evidence checks and fail-closed
    SELL fences. One historical KIS call can still be slow; READY interval
    acceptance measures and rejects that residual risk.
    """
    global _DEFERRED_PHASE_CURSOR
    from trader.us.protective_stop_obligation import load_pending_stop_obligations
    if not load_pending_stop_obligations(env="practice"):
        return {"tp":{"checked":0,"total":0,"cancel_authorized":False},
                "settlement":{"checked":0,"settled":0,"blocked":0,"total_pending":0},
                "phase":"no_debt"}
    date_scope = {"current_orders_only": True} if current_orders_only else {}
    phase = "tp" if (_DEFERRED_PHASE_CURSOR % 2 == 0) else "settlement"
    _DEFERRED_PHASE_CURSOR += 1
    if phase == "tp":
        tp = recover_stop_tp_conflicts_once(
            provider=provider,trade_date=trade_date,max_candidates=1, **date_scope,
        )
        return {"tp":tp,"settlement":{"status":"DEFERRED_NEXT_CYCLE"},
                "phase":"tp"}
    # The historical GET-only facade cannot acquire a missing/expired balance
    # on the writer. Do not enter settlement just to throw
    # HISTORICAL_BALANCE_NOT_PREFETCHED repeatedly after publishing READY.
    # Keep each obligation fenced until the reader supplies fresh evidence.
    if historical_balance_available is False:
        return {
            "tp": {"status": "DEFERRED_NEXT_CYCLE"},
            "settlement": {"status": "DEFERRED_NO_FRESH_EVIDENCE",
                           "checked": 0, "settled": 0},
            "phase": "settlement",
        }
    from trader.us.execution.protective_stop_settlement_worker import (
        settle_verified_stop_debts_once,
    )
    settled=settle_verified_stop_debts_once(
        provider=provider,trade_date=trade_date,limit=1, **date_scope,
    )
    return {"tp":{"status":"DEFERRED_NEXT_CYCLE"},"settlement":settled,
            "phase":"settlement"}


def run_current_day_protective_tp_once(
    *, provider: Any, trade_date: str, deadline_seconds: float = 5.0,
) -> dict:
    """Current-day stop/TP conflict recovery only, under a strict GET budget.

    Historical original-date repair is AM_START/CLOSE only. This is called
    exclusively by the already-authoritative Stage4 writer AFTER READY.
    No new economic writer or cancel authority is introduced. A provider
    without a bounded fork is intentionally deferred, not called unbounded.
    """
    limit = max(1.0, min(5.0, float(deadline_seconds)))
    fork = getattr(provider, "fork_for_stage", None)
    if not callable(fork):
        return {"status": "DEFERRED_UNBOUNDED_PROVIDER"}
    try:
        bounded = fork(stage_deadline=time.monotonic() + limit)
        result = recover_stop_tp_conflicts_once(
            provider=bounded, trade_date=trade_date,
            max_candidates=1, current_orders_only=True,
        )
        return {"status": "OK" if not result.get("statuses") else "INSPECT",
                "checked": int(result.get("checked") or 0),
                "total": int(result.get("total") or 0),
                "cancel_authorized": bool(result.get("cancel_authorized")),
                "statuses": list(result.get("statuses") or ())}
    except Exception as exc:
        logger.warning(
            "[US_STAGE4][CURRENT_DAY_PROTECTIVE_TP_DEFERRED] type=%s "
            "original_date_get=DISABLED protection=FENCED",
            type(exc).__name__,
        )
        return {"status": "DEFERRED_ERROR", "error_type": type(exc).__name__}


def report_stop_recovery_at_boundary(*, provider: Any, trade_date: str, phase: str) -> None:
    from trader.us.execution.protective_stop_settlement_worker import settle_verified_stop_debts_once
    from trader.us.protective_stop_obligation import refresh_soft_stop_fill_progress

    for operation in (refresh_soft_stop_fill_progress, recover_stop_tp_conflicts_once, settle_verified_stop_debts_once):
        try:
            fork = getattr(provider, "fork_for_stage", None)
            # Close has no new entry routing deadline. The settlement phase
            # needs a three-exchange balance, durable reads, and original-day
            # order books; 10s can expire before the first original GET.
            # Keep ordinary/AM_START checks and intraday Stage4 budgets as-is.
            budget = (45.0 if phase == "CLOSE"
                      and operation is settle_verified_stop_debts_once else 10.0)
            started = time.monotonic()
            deadline = started + budget
            bounded = fork(stage_deadline=deadline) if callable(fork) else provider
            kwargs={"deadline_monotonic":deadline} if operation is settle_verified_stop_debts_once else {}
            result = operation(provider=bounded, trade_date=trade_date,**kwargs)
            logger.info("[US_STAGE4][STOP_BOUNDARY_BUDGET] phase=%s operation=%s budget_sec=%.1f elapsed_sec=%.3f",
                        phase, operation.__name__, budget, time.monotonic() - started)
            statuses = set(result.get("statuses") or ())
            unresolved = (
                result.get("status") == "DEFERRED_BUDGET"
                or bool(statuses - {"CANCEL_TERMINAL_RECONCILED"})
                or int(result.get("total_pending") or 0) > int(result.get("settled") or 0)
                or int(result.get("total") or 0) > int(result.get("checked") or 0)
            )
            logger.log(
                logging.WARNING if unresolved else logging.INFO,
                "[US_STAGE4][STOP_BOUNDARY_RECOVERY] phase=%s operation=%s status=%s result=%s",
                phase, operation.__name__, "RECOVERY_UNRESOLVED" if unresolved else "OK", result,
            )
        except Exception as exc:
            logger.warning(
                "[US_STAGE4][STOP_BOUNDARY_RECOVERY] phase=%s operation=%s "
                "status=RECOVERY_UNRESOLVED error_type=%s action=CONTINUE",
                phase, operation.__name__, type(exc).__name__,
            )


def publish_health(conn: Any, *, scope: dict, generation: str,
                   state: str, result: dict | None=None) -> None:
    # Only READY supplies fresh reconciliation numbers.  FAILED/STOPPED are
    # liveness transitions, not new KIS evidence: preserve the last verified
    # pending/unresolved/fill counters and never invent ERROR/1 on shutdown.
    # The generation predicate also prevents an old writer's finally block
    # from overwriting a newer writer's READY row.
    if state in {"FAILED", "STOPPED"}:
        conn.execute(text("""
            UPDATE us_stage4_reconcile_health
               SET worker_state=:state, evidence_at=NULL, updated_at=NOW()
             WHERE env=:env AND account_fingerprint=:account
               AND trading_epoch_id=:epoch
               AND writer_generation=CAST(:generation AS uuid)
        """), {"env":scope["env"], "account":scope["account_id"],
               "epoch":scope["trading_epoch_id"], "generation":generation,
               "state":state})
        return
    # STARTING is non-authorizing. It replaces a prior generation's READY
    # with evidence_at=NULL before the first KIS request. Requires migration
    # 0060 (worker_state check); deployment must apply the schema first.
    if state not in {"READY", "STARTING"}:
        raise ValueError("US_STAGE4_HEALTH_STATE_UNSUPPORTED")
    result=result or {}
    conn.execute(text("""
        INSERT INTO us_stage4_reconcile_health
        (env,account_fingerprint,trading_epoch_id,writer_generation,worker_state,
         evidence_at,reconcile_status,replay_status,pending_count,
         unresolved_count,filled_rows,updated_at)
        VALUES (:env,:account,:epoch,CAST(:generation AS uuid),:state,
                CASE WHEN :state='READY' THEN NOW() ELSE NULL END,
                :reconcile,:replay,:pending,:unresolved,:fills,NOW())
        ON CONFLICT (env,account_fingerprint,trading_epoch_id)
        DO UPDATE SET
            writer_generation=EXCLUDED.writer_generation,
            worker_state=EXCLUDED.worker_state,
            evidence_at=EXCLUDED.evidence_at,
            reconcile_status=EXCLUDED.reconcile_status,
            replay_status=EXCLUDED.replay_status,
            pending_count=EXCLUDED.pending_count,
            unresolved_count=EXCLUDED.unresolved_count,
            filled_rows=EXCLUDED.filled_rows,
            updated_at=NOW()
    """),{"env":scope["env"],"account":scope["account_id"],
          "epoch":scope["trading_epoch_id"],"generation":generation,
          "state":state,"reconcile":result.get("reconcile_status","ERROR"),
          "replay":result.get("replay_status","ERROR"),
          "pending":int(result.get("pending_count") or 0),
          "unresolved":int(result["unresolved_count"]) if "unresolved_count" in result else 1,
          "fills":int(result.get("filled_rows") or 0)})


def session_parent_alive(*, expected_pid: int, observed_ppid: int) -> bool:
    """An orphan Stage4 must release its singleton lock for bounded AM retry.

    Compare the actual kernel-reported parent PID, not a PID file or a stale
    cached lock owner. The read-only independent evidence receiver survives.
    """
    return int(expected_pid) > 1 and int(observed_ppid) == int(expected_pid)


def main() -> int:
    # The runner redirects this subprocess stderr to a mode-0600 WSL log.
    # Without a handler, INFO readiness and deferred-repair trace is invisible.
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    parser=argparse.ArgumentParser()
    parser.add_argument("--trade-date",required=True)
    parser.add_argument("--session-run-id",required=True)
    parser.add_argument("--parent-pid",type=int,default=0)
    parser.add_argument("--env",default="practice")
    parser.add_argument("--interval-sec",type=int,default=10)
    args=parser.parse_args()
    # Prove the actual CHILD process source before it can publish STARTING
    # or READY. Never silently accept yesterday's WSL code pin.
    from trader.us.execution.stage4_code_integrity import assert_stage4_worker_code_pin
    _code_pin = assert_stage4_worker_code_pin(
        trade_date=args.trade_date,
        expected_sha=os.getenv("US_CODE_SHA", ""),
    )
    logger.info(
        "[US_STAGE4][CHILD_CODE_PIN_VERIFIED] trade_date=%s head_short=%s",
        args.trade_date, _code_pin[:12],
    )
    if (args.env!="practice"
            or os.getenv("KIS_ENV","practice").lower()!="practice"
            or os.getenv("US_RECONCILE_WORKER_MODE")!="WORKER"
            or os.getenv("US_STAGE4_WRITER_AUTHORIZED")!="1"
            or os.getenv("US_SHARED_KIS_LIMITER_ENABLED")!="1"
            or os.getenv("US_ACCOUNT_RESERVATION_MODE")!="ENFORCE"
            or os.getenv("US_ATOMIC_CLAIM_OUTBOX_ENABLED")!="1"
            or os.getenv("US_PROTECTIVE_STOP_LEDGER_MODE")!="ENFORCE"):
        raise RuntimeError("US_STAGE4_WORKER_NOT_AUTHORIZED")
    from trader.us.db.repos import _get_engine_or_none, _us_execution_claim_scope
    from trader.us.data_provider import USDataProvider
    engine=_get_engine_or_none()
    scope=_us_execution_claim_scope()
    if engine is None or scope["env"]!="practice" or not scope["trading_epoch_id"]:
        raise RuntimeError("US_STAGE4_WORKER_SCOPE_UNVERIFIED")
    signal.signal(signal.SIGTERM,_stop)
    signal.signal(signal.SIGINT,_stop)
    generation=str(os.getenv("US_STAGE4_EXPECTED_GENERATION") or uuid.uuid4().hex)
    logger.info("[US_STAGE4][WORKER_BOOT] observed_at_utc=%s generation=%s trade_date=%s session_run_id=%s", datetime.now(timezone.utc).isoformat(), generation, args.trade_date, args.session_run_id)
    from trader.us.execution.stage4_phase_latency import RollingStage4Latency
    ready_window = RollingStage4Latency(size=128)
    logger.info(
        "[US_STAGE4][RECOVERY_BOUNDARY_ONLY] historical=AM_START_AND_CLOSE "
        "current_day_reconcile=EVERY_CYCLE no_intra_session_deferred_tp=1"
    )
    last_ready_mono: float | None = None
    _ack_cursor: int | None = None
    # A durable broker receipt can appear before an ACK reaches PostgreSQL.
    # Poll the private inbox without opening a second economic writer.
    from trader.us.execution.fill_evidence_inbox import (
        has_pending_evidence, identity_key, inbox_path,
    )
    _inbox_scope_key = identity_key(
        env=scope["env"], account_id=scope["account_id"],
        epoch_id=scope["trading_epoch_id"], trade_date=args.trade_date,
    )
    _inbox_file = inbox_path(
        env=scope["env"], account_id=scope["account_id"],
        epoch_id=scope["trading_epoch_id"], trade_date=args.trade_date,
    )
    _last_inbox_wake_at = -1e9
    # Hold only the dedicated one-writer advisory lock. It is distinct from
    # the short-lived trade reservation leases, so it does not hold KIS HTTP.
    with engine.connect() as lease:
        granted=lease.execute(text("SELECT pg_try_advisory_lock(:key)"),
                              {"key":advisory_key(scope)}).scalar_one()
        lease.commit()  # session advisory lock remains held, no idle DB TX
        if not granted:
            raise RuntimeError("US_STAGE4_DUPLICATE_WRITER")
        try:
            # Fail closed for ACK wake diagnostics; normal current-day fills
            # still reconcile on the existing ten-second fallback schedule.
            try:
                _ack_cursor = read_scoped_ack_count(
                    conn=lease, scope=scope, trade_date=args.trade_date,
                )
                lease.rollback()
            except Exception as exc:
                lease.rollback()
                logger.warning("[US_STAGE4][ACK_WAKE_UNAVAILABLE] type=%s",
                               type(exc).__name__)
                _ack_cursor = None
            # Publish a strictly non-authorizing identity before KIS provider
            # initialization. Crash during provider startup is now visible in
            # account+epoch+generation-scoped PostgreSQL health, not inferred
            # from missing READY. The heartbeat reader only accepts READY.
            with engine.begin() as conn:
                publish_health(conn, scope=scope, generation=generation, state="STARTING")
            logger.info("[US_STAGE4][WORKER_STARTING] generation=%s", generation)
            provider=USDataProvider(offline=False,env="practice")
            while not _STOP:
                if args.parent_pid and not session_parent_alive(
                    expected_pid=args.parent_pid, observed_ppid=os.getppid(),
                ):
                    logger.error(
                        "[US_STAGE4][PARENT_LOST] action=STOP_AND_UNLOCK "
                        "new_order_authority=DENIED independent_fill_inbox=PRESERVED",
                    )
                    break
                started=time.monotonic()
                cycle_id=uuid.uuid4().hex
                token=_stage4_cycle_id.set(cycle_id)
                logger.info("[US_STAGE4][CYCLE_START] cycle_id=%s observed_at_utc=%s generation=%s",cycle_id,datetime.now(timezone.utc).isoformat(),generation)
                try:
                    result=run_reconcile_once(
                        provider=provider,trade_date=args.trade_date,
                        session_run_id=args.session_run_id,
                        writer_generation=generation,conn=lease,scope=scope,
                    )
                    # If the checkout changed after startup, the worker must
                    # fail closed rather than reporting READY with mixed code.
                    assert_stage4_worker_code_pin(
                        trade_date=args.trade_date,
                        expected_sha=_code_pin,
                    )
                    with engine.begin() as conn:
                        publish_health(conn,scope=scope,generation=generation,
                                       state="READY",result=result)
                    ready_now = time.monotonic()
                    logger.info("[US_STAGE4][CYCLE_READY_PUBLISHED] cycle_id=%s observed_at_utc=%s elapsed_ms=%.1f generation=%s",cycle_id,datetime.now(timezone.utc).isoformat(),(ready_now-started)*1000.0,generation)
                    if last_ready_mono is not None:
                        interval_ms = max(0.0, (ready_now - last_ready_mono) * 1000.0)
                        window = ready_window.observe(interval_ms)
                        logger.info(
                            "[US_STAGE4][READY_INTERVAL] interval_ms=%.1f "
                            "count=%d p50_ms=%s p95_ms=%s p99_ms=%s max_ms=%s "
                            "threshold_ms=30000",
                            interval_ms, window["count"], window["p50_ms"],
                            window["p95_ms"], window["p99_ms"],
                            window["max_ms"],
                        )
                        if interval_ms >= 30000:
                            logger.error(
                                "[US_STAGE4][READY_INTERVAL_STALE_RISK] "
                                "interval_ms=%.1f threshold_ms=30000",
                                interval_ms,
                            )
                    last_ready_mono = ready_now
                    from trader.us.execution.reconcile_shadow_worker import (
                        observer_report_path,save_diagnostic_atomic,
                    )
                    save_diagnostic_atomic(
                        observer_report_path(args.trade_date,args.session_run_id),
                        {"sampled_at_utc":datetime.now(timezone.utc).isoformat(),
                         "read_status":"OK","worker_state":"READY",
                         "writer_generation":generation,
                         "pending_order_count":result["pending_count"],
                         "active_claim_count":result["unresolved_count"]},
                    )
                    # Historical recovery is exclusively AM/Close.
                    # P08 V3: retaining current-day protective TP conflicts is
                    # mandatory even when historical debt must be deferred.
                    # Run a bounded, writer-owned current-date task AFTER
                    # current fills/claims/ACK are reconciled and READY posted.
                    # Never invent terminal broker proof or extend the 30s
                    # authorization freshness contract for this task.
                    recovery = run_current_day_protective_tp_once(
                        provider=provider, trade_date=args.trade_date,
                    )
                    if recovery.get("status") not in {"OK", "INSPECT"}:
                        logger.warning(
                            "[US_STAGE4][CURRENT_DAY_PROTECTIVE_TP_UNVERIFIED] "
                            "status=%s action=KEEP_LOCAL_CLAIM_FENCES",
                            recovery.get("status"),
                        )

                except Exception as exc:
                    logger.exception("[US_STAGE4][RECONCILE_FAILURE] cycle_id=%s elapsed_ms=%.1f type=%s",cycle_id,(time.monotonic()-started)*1000.0,type(exc).__name__)
                    with engine.begin() as conn:
                        publish_health(conn,scope=scope,generation=generation,
                                       state="FAILED")
                _stage4_cycle_id.reset(token)
                wait=max(0.0,max(5,args.interval_sec)-(time.monotonic()-started))
                # Python sleep can resume after SIGTERM (PEP 475). Poll the
                # stop flag so normal shutdown reaches publish_health(STOPPED)
                # instead of waiting for the parent's five-second kill timer.
                sleep_deadline=time.monotonic()+wait
                _last_ack_poll = 0.0
                _last_inbox_poll = 0.0
                _parent_lost = False
                while not _STOP:
                    if args.parent_pid and not session_parent_alive(
                        expected_pid=args.parent_pid, observed_ppid=os.getppid(),
                    ):
                        _parent_lost = True
                        logger.error(
                            "[US_STAGE4][PARENT_LOST_IDLE] "
                            "action=RELEASE_WRITER_LOCK retain_fill_inbox=1",
                        )
                        break
                    remaining=sleep_deadline-time.monotonic()
                    if remaining<=0:
                        break
                    _now_poll = time.monotonic()
                    if (_now_poll - _last_inbox_poll >= 0.5
                            and _now_poll - _last_inbox_wake_at >= 5.0):
                        _last_inbox_poll = _now_poll
                        try:
                            if has_pending_evidence(
                                _inbox_file, scope_key=_inbox_scope_key,
                            ):
                                _last_inbox_wake_at = _now_poll
                                logger.info(
                                    "[US_STAGE4][INDEPENDENT_KIS_FILL_WAKE] "
                                    "action=PRIORITY_ATOMIC_SETTLEMENT "
                                    "writer=SINGLE_STAGE4 order_submit=0",
                                )
                                break
                        except Exception as _inbox_wake_exc:
                            logger.warning(
                                "[US_STAGE4][FILL_WAKE_UNAVAILABLE] type=%s "
                                "fallback=REGULAR_STAGE4_CYCLE",
                                type(_inbox_wake_exc).__name__,
                            )
                    if _now_poll-_last_ack_poll >= 1.0:
                        _last_ack_poll = _now_poll
                        try:
                            _observed_ack = read_scoped_ack_count(
                                conn=lease, scope=scope,
                                trade_date=args.trade_date,
                            )
                            lease.rollback()
                            if _ack_cursor is None:
                                _ack_cursor = _observed_ack
                            elif ack_count_changed_for_fill_priority(
                                previous=_ack_cursor, current=_observed_ack,
                            ):
                                logger.info(
                                    "[US_STAGE4][ACK_FILL_PRIORITY_WAKE] "
                                    "new_scoped_acks=%d action=EARLY_GET_AND_ATOMIC_SETTLEMENT "
                                    "order_submit=0",
                                    _observed_ack - _ack_cursor,
                                )
                                _ack_cursor = _observed_ack
                                break
                            else:
                                _ack_cursor = _observed_ack
                        except Exception as exc:
                            lease.rollback()
                            logger.warning(
                                "[US_STAGE4][ACK_WAKE_POLL_FAILED] type=%s "
                                "fallback=REGULAR_STAGE4_CYCLE",
                                type(exc).__name__,
                            )
                    time.sleep(min(0.25,remaining))
                if _parent_lost:
                    break
        finally:
            with engine.begin() as conn:
                publish_health(conn,scope=scope,generation=generation,state="STOPPED")
            lease.execute(text("SELECT pg_advisory_unlock(:key)"),
                          {"key":advisory_key(scope)})
            lease.commit()
    return 0


if __name__=="__main__":
    raise SystemExit(main())
