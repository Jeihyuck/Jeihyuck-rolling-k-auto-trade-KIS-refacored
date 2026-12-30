"""Consume an already-collected KR receipt during a balance circuit wait.

The existing serial advisory-lock owner is the only economic writer. No
network-capable KIS client, order permit, balance cache, or full tick enters
this lane. The independently collected native evidence and existing exact
target reconciliation gates remain the only source of economics.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import logging
import os

LOG = logging.getLogger(__name__)


@dataclass(frozen=True, repr=False)
class _AccountOnly:
    env: str
    CANO: str
    ACNT_PRDT_CD: str


@dataclass(frozen=True, repr=False)
class DeferredReceiptWitness:
    account: _AccountOnly
    failed_run_id: str
    day: date

    @classmethod
    def capture(cls, *, kis, env, failed_run_id, day):
        # Only the already-authenticated client from THIS degraded tick can
        # supply account identity. Never construct/refresh a KIS client here.
        if env != "practice" or getattr(kis, "env", None) != "practice":
            return None
        cano = getattr(kis, "CANO", None)
        product = getattr(kis, "ACNT_PRDT_CD", None)
        if (
            not getattr(kis, "token", None)
            or not isinstance(cano, str) or not cano.isascii() or not cano.isdigit()
            or not isinstance(product, str) or not product.isascii() or not product.isdigit()
            or not isinstance(failed_run_id, str) or not failed_run_id
            or type(day) is not date
        ):
            return None
        # Do not retain credentials or any callable broker methods.
        return cls(_AccountOnly(env, cano, product), failed_run_id, day)


def canonical_writer_current(*, lock_conn, runs_repo, guard_id, guard_spec):
    """Read the *existing* xact lock and active guard; never reacquire it.

    False signifies a definite loss. None signifies unverified proof; either
    way the receipt lane is fenced. This performs no database mutation.
    """
    if not guard_id or not guard_spec:
        return False
    if lock_conn.closed or lock_conn.invalidated or not lock_conn.in_transaction():
        return False
    if lock_conn.dialect.name != "postgresql":
        return None
    try:
        from sqlalchemy import text
        from trader.db.locks import LOCK_KEY
        held = lock_conn.execute(text("""
            SELECT EXISTS (
              SELECT 1 FROM pg_locks
              WHERE locktype='advisory' AND granted AND mode='ExclusiveLock'
                AND pid=pg_backend_pid() AND objsubid=1
                AND classid::bigint=:classid AND objid::bigint=:objid
            )
        """), {"classid": (LOCK_KEY >> 32) & 0xFFFFFFFF,
                  "objid": LOCK_KEY & 0xFFFFFFFF}).scalar()
        if held is not True:
            return False if held is False else None
        active = runs_repo.find_active_session_today(
            env="practice", strategy=guard_spec["strategy"],
            run_window=guard_spec["run_window"], phase=guard_spec["phase"],
        )
        return bool(active and str(active.get("run_id") or "") == str(guard_id)
                    and not active.get("finished_at"))
    except Exception as exc:
        LOG.warning("[KR_BALANCE][RECEIPT_WRITER_UNVERIFIED] type=%s", type(exc).__name__)
        return None


def pump_one_deferred_receipt(
    *, witness, current_failed_run_id, guard_id, scope, day, path, key, seen,
    engine, stopped, now, monotonic, circuit_remaining, session_end,
    exit_grace_sec, tick_budget_sec, run_with_timeout, owner_check,
    resolve_scope, context_factory, probe, drain, expected_path, expected_key,
):
    """Best-effort, one exact durable inbox receipt, within actual open wait.

    The normal runner already uses the hard timeout around this same
    reconciliation path. Do not start a DB operation if fewer than 15s
    remain: this is *admission* within an existing circuit/session budget,
    not a new timeout on the normal trading/settlement route. If interrupted,
    the inbox stays pending unless the existing readback proved it applied.
    """
    if (
        not isinstance(witness, DeferredReceiptWitness)
        or witness.failed_run_id != str(current_failed_run_id or "")
        or witness.day != day
        or not guard_id or not scope or not path or not key
        or os.getenv("WSL_RUN_MARKET") != "KR"
        or os.getenv("KIS_ENV") != "practice"
        or os.getenv("KR_FILL_EVIDENCE_COLLECTOR_ENABLED", "1") != "1"
        or os.getenv("KR_SHARED_HTTP_BUDGET_ENABLED") != "1"
        or os.getenv("KR_BALANCE_DEFERRED_RECEIPTS_ENABLED", "1") != "1"
        or stopped()
    ):
        return "noop"
    if now().date() != day:
        return "noop"
    # Leave one second for ordinary scheduler/cancellation bookkeeping. Do
    # not consume the normal full tick's separate 600s limit.
    budget = int(max(0.0, min(circuit_remaining(),
        (session_end - now()).total_seconds()-exit_grace_sec, tick_budget_sec)-1.0))
    if budget < 15:
        return "noop"

    deadline = monotonic() + budget

    def bounded():
        if stopped() or now().date() != day:
            return "noop"
        if path != expected_path(scope, day) or key != expected_key(scope, day):
            return "noop"
        hint = probe(path, key, seen)
        if (not isinstance(hint, dict) or hint.get("kind") != "KR_FILL_EVIDENCE_PENDING"
                or hint.get("is_order_authorization") is not False):
            return "noop"
        writer = owner_check()
        if writer is False:
            return "writer_lost"
        if writer is not True:
            return "noop"
        # This compares explicit account fields against configured account +
        # current ACTIVE epoch. The adapter has NO API methods/token.
        if resolve_scope(engine=engine, env="practice", kis=witness.account) != scope:
            return "noop"
        if stopped() or now().date() != day or min(
            deadline-monotonic(), circuit_remaining(),
            (session_end-now()).total_seconds()-exit_grace_sec,
        ) < 15:
            return "noop"
        # Attribute to the verified active session guard, NEVER an unrelated
        # or finalized failed tick. The context strategy is explicitly PB1,
        # like the normal canonical reconciliation (outer strategy may be
        # best_k_meta). No extra runs row or tick is synthesized.
        ctx = context_factory(guard_id)
        if (getattr(ctx, "env", None) != "practice"
                or getattr(ctx, "strategy", None) != "pb1_pullback_close"
                or str(getattr(ctx, "run_id", "") or "") != str(guard_id)):
            return "noop"
        n = drain(engine=engine, kis=witness.account, ctx=ctx,
                  scope=scope, day=day, limit=1, base=path.parent)
        LOG.info("[KR_BALANCE][DEFERRED_RECEIPT] exact_readback_count=%d "
                 "guard_run_id=%s failed_tick_run_id=%s order_authorization=0 "
                 "balance_api_calls=0 full_tick=0", n, guard_id, witness.failed_run_id)
        return "attempted"

    try:
        return run_with_timeout(timeout_sec=budget, call=bounded)
    except Exception as exc:
        # Existing durable native readback controls retry/commit. Never
        # promote a caught failure to success or consume a canonical hint.
        LOG.warning("[KR_BALANCE][DEFERRED_RECEIPT_FAILED] type=%s action=KEEP_INBOX_PENDING",
                    type(exc).__name__)
        return "attempted"
