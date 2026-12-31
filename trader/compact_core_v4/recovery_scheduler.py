"""Durable, account-scoped fair rotation for isolated cancellation review.

The native #533 worker rotated outstanding stop debts in process. The V4
cursor is independent of order authority and survives a restart. An active
batch prevents overlapping source lookups by competing workers. Only explicit
completion or verified stopped-owner recovery can release that scheduling
claim; neither operation touches claims, reservations, balances or economics.
"""
from dataclasses import dataclass
from hashlib import sha256
from uuid import uuid4

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from trader.execution_state import SemanticActionIdentity
from .boundary_recovery import IsolatedBoundaryRecovery, RecoveryTarget
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway
from .recovery_budget import BoundaryRecoveryBudget, RecoveryBudgetExpired
from .boundary_budget_errors import is_native_budget_timeout


@dataclass(frozen=True)
class RecoveryLease:
    scope: Scope
    token: str
    owner_generation: str
    attempt_ids: tuple[str,...]

    def __post_init__(self):
        if (not isinstance(self.scope,Scope) or not isinstance(self.token,str) or not self.token
                or not isinstance(self.owner_generation,str) or not self.owner_generation
                or not isinstance(self.attempt_ids,tuple) or not 1<=len(self.attempt_ids)<=4
                or not all(isinstance(x,str) and x for x in self.attempt_ids)
                or len(set(self.attempt_ids))!=len(self.attempt_ids)):
            raise ValueError("exact recovery lease required")


@dataclass(frozen=True)
class RecoveryBatch:
    scope: Scope
    token: str
    owner_generation: str
    targets: tuple[RecoveryTarget,...]

    @property
    def lease(self):
        return RecoveryLease(self.scope,self.token,self.owner_generation,tuple(t.attempt_id for t in self.targets))


@dataclass(frozen=True)
class RecoverySelection:
    status: str
    batch: RecoveryBatch | None = None


@dataclass(frozen=True)
class ScheduledRecoveryResult:
    selection: str
    batch: RecoveryBatch | None
    outcomes: tuple[str,...] = ()
    finalization: str | None = None


def _budget_error(exc):
    return isinstance(exc,RecoveryBudgetExpired) or is_native_budget_timeout(exc)


class IsolatedRecoveryScheduler:
    def __init__(self,gateway):
        if not isinstance(gateway,IsolatedReservationGateway):
            raise ValueError("isolated gateway required")
        self.g=gateway

    @staticmethod
    def _key(scope):
        return {"market":scope.market,"account":sha256(scope.account.encode()).hexdigest()}

    def _targets(self,conn,scope,key,last,limit,budget):
        g=self.g;r,a,t,k,w=g.reservations,g.actions,g.attempts,g.ack_bindings,g.writer
        q=(sa.select(r.c.attempt_id,r.c.symbol,a.c.env,a.c.account_id,a.c.market,a.c.trading_epoch_id,
                       a.c.strategy_owner,a.c.lifecycle_id,a.c.action,a.c.trade_date,a.c.action_instance)
           .select_from(r.join(a,r.c.action_key==a.c.action_key)
                       .join(t,r.c.attempt_id==t.c.attempt_id)
                       .join(k,r.c.attempt_id==k.c.attempt_id)
                       .join(w,sa.and_(r.c.market==w.c.market,r.c.account==w.c.account)))
           .where(g._where(r,key),r.c.terminal.is_(False),
                  a.c.env=="practice",a.c.market==scope.market,a.c.account_id==key["account"],
                  a.c.trading_epoch_id==scope.epoch,a.c.trade_date<=scope.trading_date,
                  a.c.active_attempt_id==r.c.attempt_id,t.c.action_key==a.c.action_key,
                  t.c.attempt_state.in_(("ACKED","PARTIALLY_FILLED")),t.c.authoritative.is_(True),
                  t.c.client_order_key==r.c.client_key,t.c.requested_qty==r.c.requested,
                  w.c.epoch==scope.epoch,r.c.writer_term==w.c.term,
                  k.c.market==scope.market,k.c.account==key["account"],k.c.symbol==r.c.symbol,
                  k.c.side=="SELL",k.c.trade_date==a.c.trade_date,k.c.client_key==r.c.client_key,
                  k.c.broker_order_no!="",k.c.exchange!="",k.c.proof_digest!="")
           .order_by(r.c.attempt_id))
        budget.prepare(conn,"rotation_forward",reserve=.25)
        forward=q if last is None else q.where(r.c.attempt_id>last)
        selected=conn.execute(forward.limit(limit)).mappings().all()
        if last is not None and len(selected)<limit:
            budget.prepare(conn,"rotation_wrap",reserve=.25)
            selected+=conn.execute(q.where(r.c.attempt_id<=last).limit(limit-len(selected))).mappings().all()
        budget.require("rotation_read_done",reserve=.25)
        return tuple(RecoveryTarget(SemanticActionIdentity(row["env"],row["account_id"],row["market"],
                    row["trading_epoch_id"],row["strategy_owner"],row["lifecycle_id"],row["action"],
                    row["trade_date"],row["action_instance"]),row["symbol"],row["attempt_id"]) for row in selected)

    def select(self, *, scope, owner_generation, budget, limit=4):
        if (not isinstance(scope,Scope) or not isinstance(owner_generation,str) or not owner_generation
                or not isinstance(budget,BoundaryRecoveryBudget) or type(limit) is not int or not 1<=limit<=4):
            raise ValueError("exact scope, owner and bounded limit required")
        key=self._key(scope);table=self.g.recovery_cursor
        try:
            budget.require("rotation_connect",reserve=.25)
            with self.g.engine.begin() as conn:
                # Existing cursors need only their normal exclusive lock.
                # Bootstrap is a separate, conflict-safe path; re-lock after
                # insert because another worker may have created the row.
                budget.prepare(conn,"rotation_lock",reserve=.25)
                row=self.g._locked(conn,table,key,"market")
                if row is None:
                    budget.prepare(conn,"rotation_seed",reserve=.25)
                    insert=pg_insert if conn.dialect.name=="postgresql" else sqlite_insert
                    conn.execute(insert(table).values(**key).on_conflict_do_nothing())
                    budget.prepare(conn,"rotation_bootstrap_lock",reserve=.25)
                    row=self.g._locked(conn,table,key,"market")
                    if row is None:
                        raise RuntimeError("RECOVERY_CURSOR_BOOTSTRAP_UNPROVEN")
                if row["active_token"] is not None:
                    return RecoverySelection("RECOVERY_BATCH_ACTIVE")
                targets=self._targets(conn,scope,key,row["last_attempt_id"],limit,budget)
                if not targets:return RecoverySelection("NO_CANCEL_CANDIDATES")
                token=uuid4().hex
                # Persist first attempted slot at selection. On a verified
                # stopped-owner crash the next round still moves past it.
                budget.prepare(conn,"rotation_claim",reserve=.25)
                conn.execute(table.update().where(self.g._where(table,key)).values(
                    last_attempt_id=targets[0].attempt_id,prior_attempt_id=row["last_attempt_id"],
                    active_token=token,owner_generation=owner_generation,
                    batch_epoch=scope.epoch,batch_date=scope.trading_date,
                    active_ids=[t.attempt_id for t in targets]))
                budget.require("rotation_claim_before_commit",reserve=.25)
            return RecoverySelection("SELECTED",RecoveryBatch(scope,token,owner_generation,targets))
        except (RecoveryBudgetExpired,sa.exc.DBAPIError) as exc:
            if _budget_error(exc):return RecoverySelection("DEFERRED_BUDGET")
            raise

    def complete(self, *, batch, outcomes, budget):
        """A separate bounded bookkeeping transaction, not broker/ledger work.

        The retry cursor advances through the attempted prefix only. An
        unattempted tail is not dropped. All unresolved order fences survive.
        """
        if (not isinstance(batch,RecoveryBatch) or not isinstance(outcomes,tuple)
                or not batch.targets or len(outcomes)!=len(batch.targets) or not all(isinstance(x,str) and x for x in outcomes)
                or not isinstance(budget,BoundaryRecoveryBudget)):
            raise ValueError("exact selected batch and results required")
        # These statuses arise before any original book lookup. Preserve the
        # exact pre-selection cursor, including multi-target batches; unlike
        # verified crash abandonment no first-slot guess is justified.
        source_deferred=any(x in ("BALANCE_READ_ACTIVE","BALANCE_RETRY_DEFERRED","BALANCE_WRITER_FENCED",
                                  "BALANCE_PHYSICAL_RELEASE_UNPROVEN","BALANCE_PHYSICAL_PROCESS_UNPROVEN") for x in outcomes)
        last=batch.targets[0].attempt_id
        for target,outcome in zip(batch.targets,outcomes):
            if outcome=="NOT_ATTEMPTED_BUDGET":break
            last=target.attempt_id
            if outcome=="DEFERRED_BUDGET":break
        return self._finish(lease=batch.lease,last=last,budget=budget,abandon=False,restore_prior=source_deferred)

    def active_lease(self, *, scope, budget):
        """Read the durable scheduling claim after restart (no economic state)."""
        if not isinstance(scope,Scope) or not isinstance(budget,BoundaryRecoveryBudget):
            raise ValueError("exact scope and budget required")
        table=self.g.recovery_cursor;key=self._key(scope)
        budget.require("rotation_inspect_connect")
        with self.g.engine.connect() as conn:
            budget.prepare(conn,"rotation_inspect_active")
            row=conn.execute(sa.select(table).where(self.g._where(table,key))).mappings().one_or_none()
            budget.require("rotation_inspect_done")
        if row is None or row["active_token"] is None:return None
        old_scope=Scope(scope.market,scope.account,row["batch_date"],row["batch_epoch"])
        return RecoveryLease(old_scope,row["active_token"],row["owner_generation"],tuple(row["active_ids"]))

    def abandon_stopped(self, *, lease, verified_owner_stopped, budget):
        """Explicit synthetic stop evidence required; no expiry-based takeover."""
        if verified_owner_stopped is not True:return "RECOVERY_OWNER_STOP_UNPROVEN"
        if not isinstance(lease,RecoveryLease) or not isinstance(budget,BoundaryRecoveryBudget):
            raise ValueError("exact selected lease and budget required")
        return self._finish(lease=lease,last=lease.attempt_ids[0],budget=budget,abandon=True)

    def _finish(self, *, lease,last,budget,abandon,restore_prior=False):
        g=self.g;table=g.recovery_cursor;key=self._key(lease.scope)
        try:
            budget.require("rotation_finish_connect",reserve=.25)
            with g.engine.begin() as conn:
                budget.prepare(conn,"rotation_finish_lock",reserve=.25)
                row=g._locked(conn,table,key,"market")
                if (row is None or row["active_token"]!=lease.token or row["owner_generation"]!=lease.owner_generation
                        or row["batch_epoch"]!=lease.scope.epoch or row["batch_date"]!=lease.scope.trading_date
                        or row["active_ids"]!=list(lease.attempt_ids)):
                    return "RECOVERY_BATCH_IDENTITY_UNPROVEN"
                budget.prepare(conn,"rotation_finish_update",reserve=.25)
                conn.execute(table.update().where(g._where(table,key)).values(last_attempt_id=row["prior_attempt_id"] if restore_prior else last,
                    prior_attempt_id=None,active_token=None,owner_generation=None,batch_epoch=None,batch_date=None,active_ids=None))
                budget.require("rotation_finish_before_commit",reserve=.25)
            return "RECOVERY_BATCH_ABANDONED_NO_SETTLEMENT" if abandon else "RECOVERY_BATCH_RECORDED"
        except (RecoveryBudgetExpired,sa.exc.DBAPIError) as exc:
            if _budget_error(exc):return "DEFERRED_BUDGET"
            raise

    def run(self, *, scope, owner_generation, worker, budget, completion_budget, limit=4,_retain_returned_completion=False):
        """Run one independent batch through the existing verified-source bridge.

        The completion budget is explicitly separate and can only write cursor
        metadata, never extend the original source/recovery deadline.
        """
        if (not isinstance(worker,IsolatedBoundaryRecovery) or worker.g is not self.g
                or not (isinstance(completion_budget,BoundaryRecoveryBudget) or callable(completion_budget))
                or type(_retain_returned_completion) is not bool
                or (_retain_returned_completion and (type(worker) is not IsolatedBoundaryRecovery
                    or getattr(worker.recover,"__func__",None) is not IsolatedBoundaryRecovery.recover))):
            raise ValueError("same isolated gateway and bookkeeping budget required")
        def finish_budget():
            value=completion_budget() if callable(completion_budget) else completion_budget
            if not isinstance(value,BoundaryRecoveryBudget):raise ValueError("bounded bookkeeping budget required")
            return value
        selected=self.select(scope=scope,owner_generation=owner_generation,budget=budget,limit=limit)
        if selected.batch is None:return ScheduledRecoveryResult(selected.status,None)
        batch=selected.batch
        try:
            outcomes=worker.recover(scope=scope,targets=batch.targets,budget=budget)
        except Exception as original:
            # Only the exact synchronous implementation can prove unwind.
            # A custom worker may delegate asynchronous work: retain its lease.
            if type(worker) is not IsolatedBoundaryRecovery or getattr(worker.recover,"__func__",None) is not IsolatedBoundaryRecovery.recover:
                raise
            # This call is synchronous. Only after recover has unwound can
            # this exact lease be retired. No timeout-based takeover, no
            # BaseException interception, and no inference about economics.
            try:
                cleanup=self._finish(lease=batch.lease,last=batch.targets[0].attempt_id,
                    budget=finish_budget(),abandon=True)
            except Exception:
                # Preserve the original exception and retained durable lease.
                original.add_note("RECOVERY_FAILED_LEASE_CLEANUP_UNPROVEN")
            else:
                original.add_note(cleanup)
            raise
        try:finish=self.complete(batch=batch,outcomes=outcomes,budget=finish_budget())
        except Exception:
            # The exact synchronous source already returned. An opted-in
            # cadence may retain its exact selected batch and returned
            # outcomes across even an ambiguous completion/commit error.
            # Never reconstruct a lease, guess settlement, or rerun source.
            if not _retain_returned_completion:raise
            finish="BOOKKEEPING_UNPROVEN"
        return ScheduledRecoveryResult(selected.status,batch,outcomes,finish)
