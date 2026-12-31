from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from trader.execution_state import SemanticActionIdentity


def build_execution_claim_tables(
    metadata: sa.MetaData, action_name: str, attempt_name: str,
) -> tuple[sa.Table, sa.Table]:
    actions = sa.Table(
        action_name,
        metadata,
        sa.Column("action_key", sa.String(64), primary_key=True),
        sa.Column("env", sa.String, nullable=False),
        sa.Column("account_id", sa.String, nullable=False),
        sa.Column("market", sa.String, nullable=False),
        sa.Column("trading_epoch_id", sa.String, nullable=False),
        *(
            [sa.Column("portfolio_epoch_id", sa.String),
             sa.Column("position_cycle_id", sa.String)]
            if action_name == "us_execution_claims" else []
        ),
        sa.Column("strategy_owner", sa.String, nullable=False),
        sa.Column("lifecycle_id", sa.String, nullable=False),
        sa.Column("action", sa.String, nullable=False),
        sa.Column("action_instance", sa.String),
        sa.Column("target_qty", sa.Integer, nullable=False),
        sa.Column("cumulative_filled_qty", sa.Integer),
        sa.Column("remaining_target_qty", sa.Integer),
        sa.Column("filled_qty_before_attempt", sa.Integer, nullable=False, server_default="0"),
        sa.Column("active_attempt_id", sa.String),
        sa.Column("action_state", sa.String, nullable=False),
        sa.Column("claim_conflicts", sa.Integer, nullable=False, server_default="0"),
        sa.Column("trade_date", sa.Date),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
    )
    attempts = sa.Table(
        attempt_name,
        metadata,
        sa.Column("attempt_id", sa.String, primary_key=True),
        sa.Column("action_key", sa.String(64), sa.ForeignKey(f"{action_name}.action_key"), nullable=False),
        sa.Column("attempt_no", sa.Integer, nullable=False),
        sa.Column("requested_qty", sa.Integer, nullable=False),
        sa.Column("client_order_key", sa.String),
        sa.Column("cumulative_filled_qty", sa.Integer),
        sa.Column("attempt_state", sa.String, nullable=False),
        sa.Column("authoritative", sa.Boolean, nullable=False, server_default=sa.text("false")),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()),
        sa.UniqueConstraint("action_key", "attempt_no", name=f"uq_{attempt_name}_action_attempt"),
        sa.Index(f"ix_{attempt_name}_client_key", "client_order_key"),
    )
    return actions, attempts


@dataclass(frozen=True)
class ExecutionClaim:
    acquired: bool
    action_key: str
    attempt_id: str | None = None
    reason: str = ""


@dataclass(frozen=True)
class ExecutionClaimSnapshot:
    action_key: str
    action_state: str
    target_qty: int
    cumulative_filled_qty: int | None
    remaining_target_qty: int | None
    active_attempt_id: str | None
    trade_date: date | None
    action_instance: str | None = None


class DurableExecutionClaimRepo:
    def __init__(self, engine: Any, action_table: sa.Table, attempt_table: sa.Table | None = None):
        self.engine = engine
        self.actions = action_table
        if attempt_table is None:
            attempt_name = (
                "us_execution_attempts"
                if action_table.name == "us_execution_claims"
                else "execution_attempts"
            )
            attempt_table = action_table.metadata.tables[attempt_name]
        self.attempts = attempt_table

    def _insert(self, conn: Any, table: sa.Table, values: dict) -> Any:
        dialect = conn.dialect.name
        if dialect == "postgresql":
            return pg_insert(table).values(**values)
        if dialect == "sqlite":
            return sqlite_insert(table).values(**values)
        raise RuntimeError(f"durable execution claims unsupported dialect: {dialect}")

    @staticmethod
    def _date(identity: SemanticActionIdentity) -> date | None:
        value = identity.trade_date
        if isinstance(value, datetime):
            return value.date()
        return value

    def acquire(
        self,
        identity: SemanticActionIdentity,
        *,
        attempt_id: str,
        requested_qty: int,
        fresh_validation: bool = False,
        client_order_key: str | None = None,
        retry_action_prefix: str | None = None,
        allow_partial_retry: bool = False,
        _conn: Any = None,
    ) -> ExecutionClaim:
        qty = int(requested_qty)
        if qty <= 0 or not str(attempt_id or "").strip():
            raise ValueError("submit claim requires positive quantity and attempt id")
        key = identity.action_key
        now = datetime.now(timezone.utc)
        action = self.actions
        attempt = self.attempts
        base = {
            "action_key": key,
            "env": identity.env.strip().lower(),
            "account_id": identity.account_id.strip(),
            "market": identity.market.strip().upper(),
            "trading_epoch_id": identity.trading_epoch_id.strip(),
            "strategy_owner": identity.strategy_owner.strip().upper(),
            "lifecycle_id": identity.lifecycle_id.strip(),
            "action": identity.action.strip().upper(),
            "action_instance": identity.action_instance,
            "target_qty": qty,
            "cumulative_filled_qty": 0,
            "remaining_target_qty": qty,
            "filled_qty_before_attempt": 0,
            "active_attempt_id": attempt_id,
            "action_state": "IN_FLIGHT",
            "trade_date": self._date(identity),
            "updated_at": now,
            "claim_conflicts": 0,
        }
        if _conn is None:
            with self.engine.begin() as conn:
                return self.acquire(
                    identity, attempt_id=attempt_id,
                    requested_qty=requested_qty,
                    fresh_validation=fresh_validation,
                    client_order_key=client_order_key,
                    retry_action_prefix=retry_action_prefix,
                    allow_partial_retry=allow_partial_retry,
                    _conn=conn,
                )
        conn = _conn
        if conn.dialect.name == "postgresql":
            scope = json.dumps(
                (
                    identity.env.strip().lower(),
                    identity.account_id.strip(),
                    identity.market.strip().upper(),
                    identity.trading_epoch_id.strip(),
                    identity.strategy_owner.strip().upper(),
                    identity.lifecycle_id.strip(),
                ),
                separators=(",", ":"),
            )
            lock_id = int.from_bytes(
                hashlib.sha256(scope.encode("utf-8")).digest()[:8],
                byteorder="big",
                signed=True,
            )
            conn.execute(sa.select(sa.func.pg_advisory_xact_lock(lock_id)))
        if retry_action_prefix:
            prefix = str(retry_action_prefix).strip().upper()
            retryable_sibling = conn.execute(
                sa.select(action.c.action_key)
                .where(
                    action.c.action_key != key,
                    action.c.env == identity.env.strip().lower(),
                    action.c.account_id == identity.account_id.strip(),
                    action.c.market == identity.market.strip().upper(),
                    action.c.trading_epoch_id == identity.trading_epoch_id.strip(),
                    action.c.strategy_owner == identity.strategy_owner.strip().upper(),
                    action.c.lifecycle_id == identity.lifecycle_id.strip(),
                    sa.or_(
                        action.c.action == prefix,
                        sa.func.substr(action.c.action, 1, len(prefix) + 1)
                        == f"{prefix}:",
                    ),
                    action.c.action_state.in_(
                        ("OPEN", "RETRYABLE", "PARTIALLY_SATISFIED")
                    ),
                    action.c.active_attempt_id.is_(None),
                )
                .limit(1)
            ).scalar_one_or_none()
            if retryable_sibling is not None:
                self._record_conflict(conn, str(retryable_sibling))
                return ExecutionClaim(
                    False, key, reason="retryable_lifecycle_action_exists",
                )
        active_sibling = conn.execute(
            sa.select(action.c.action_key)
            .where(
                action.c.action_key != key,
                action.c.env == identity.env.strip().lower(),
                action.c.account_id == identity.account_id.strip(),
                action.c.market == identity.market.strip().upper(),
                action.c.trading_epoch_id == identity.trading_epoch_id.strip(),
                action.c.strategy_owner == identity.strategy_owner.strip().upper(),
                action.c.lifecycle_id == identity.lifecycle_id.strip(),
                sa.or_(
                    action.c.action_state.in_(("IN_FLIGHT", "UNCERTAIN")),
                    action.c.active_attempt_id.is_not(None),
                ),
            )
            .limit(1)
        ).scalar_one_or_none()
        if active_sibling is not None:
            self._record_conflict(conn, str(active_sibling))
            return ExecutionClaim(
                False, key, reason="unresolved_lifecycle_action",
            )
        insert_action = self._insert(conn, action, base)
        created = conn.execute(
            insert_action.on_conflict_do_nothing(index_elements=[action.c.action_key])
            .returning(action.c.action_key)
        ).scalar_one_or_none()
        if created is not None:
            self._insert_attempt(
                conn, attempt, key, attempt_id, 1, qty, client_order_key,
            )
            return ExecutionClaim(True, key, attempt_id)

        row = conn.execute(
            sa.select(action).where(action.c.action_key == key).with_for_update()
        ).mappings().one_or_none()
        if row is None:
            raise RuntimeError("execution claim vanished during acquisition")
        if row["active_attempt_id"]:
            self._record_conflict(conn, key)
            return ExecutionClaim(False, key, reason="unresolved_attempt_active")
        if row["action_state"] not in {"OPEN", "RETRYABLE", "PARTIALLY_SATISFIED"}:
            self._record_conflict(conn, key)
            return ExecutionClaim(False, key, reason="action_not_retryable")
        if not fresh_validation:
            self._record_conflict(conn, key)
            return ExecutionClaim(False, key, reason="fresh_validation_required")
        remaining = row["remaining_target_qty"]
        remaining_qty = None if remaining is None else int(remaining)
        if (
            remaining_qty is None
            or qty > remaining_qty
            or (not allow_partial_retry and qty != remaining_qty)
        ):
            self._record_conflict(conn, key)
            return ExecutionClaim(False, key, reason="remaining_target_qty_mismatch")
        attempt_no = int(conn.execute(
            sa.select(sa.func.coalesce(sa.func.max(attempt.c.attempt_no), 0))
            .where(attempt.c.action_key == key)
        ).scalar_one()) + 1
        claimed = conn.execute(
            sa.update(action)
            .where(
                action.c.action_key == key,
                action.c.active_attempt_id.is_(None),
                action.c.action_state.in_(("OPEN", "RETRYABLE", "PARTIALLY_SATISFIED")),
                (
                    action.c.remaining_target_qty >= qty
                    if allow_partial_retry
                    else action.c.remaining_target_qty == qty
                ),
            )
            .values(
                active_attempt_id=attempt_id,
                action_state="IN_FLIGHT",
                filled_qty_before_attempt=row["cumulative_filled_qty"],
                cumulative_filled_qty=None,
                remaining_target_qty=None,
                trade_date=self._date(identity),
                updated_at=now,
            )
            .returning(action.c.action_key)
        ).scalar_one_or_none()
        if claimed is None:
            self._record_conflict(conn, key)
            return ExecutionClaim(False, key, reason="claim_race_lost")
        self._insert_attempt(
            conn, attempt, key, attempt_id, attempt_no, qty, client_order_key,
        )
        return ExecutionClaim(True, key, attempt_id)

    @staticmethod
    def _insert_attempt(
        conn: Any, attempts: sa.Table, key: str, attempt_id: str, attempt_no: int,
        qty: int, client_order_key: str | None,
    ) -> None:
        conn.execute(sa.insert(attempts).values(
            attempt_id=attempt_id,
            action_key=key,
            attempt_no=attempt_no,
            requested_qty=qty,
            client_order_key=str(client_order_key) if client_order_key else None,
            cumulative_filled_qty=None,
            attempt_state="CREATED",
            authoritative=False,
            created_at=datetime.now(timezone.utc),
            updated_at=datetime.now(timezone.utc),
        ))

    def _record_conflict(self, conn: Any, key: str) -> None:
        conn.execute(
            sa.update(self.actions)
            .where(self.actions.c.action_key == key)
            .values(
                claim_conflicts=self.actions.c.claim_conflicts + 1,
                updated_at=datetime.now(timezone.utc),
            )
        )

    def record_observation(
        self,
        identity: SemanticActionIdentity | str,
        *,
        attempt_id: str,
        state: str,
        cumulative_filled_qty: int | None,
        authoritative: bool,
        _conn: Any = None,
        _native_us_tp_pre_io: dict | None = None,
        _verified_us_terminal_sell_scope: Any = None,
    ) -> ExecutionClaimSnapshot:
        if _native_us_tp_pre_io is not None and _verified_us_terminal_sell_scope is not None:
            raise ValueError("US_CLAIM_MUTUALLY_EXCLUSIVE_OBSERVATION_PROOFS")
        state = str(state or "").strip().upper()
        if state not in {
            "CREATED", "SUBMITTED", "ACKED", "UNRESOLVED", "PARTIALLY_FILLED",
            "FILLED", "REJECTED_EXPLICIT", "CANCELLED", "CANCELLED_ZERO_FILL",
            "CANCELLED_PARTIAL_FILL", "RECONCILE_ERROR",
        }:
            raise ValueError(f"unsupported submit attempt state: {state}")
        observed_qty = None if cumulative_filled_qty is None else int(cumulative_filled_qty)
        if observed_qty is not None and observed_qty < 0:
            raise ValueError("cumulative fill quantity cannot be negative")
        key = self._action_key(identity)
        actions, attempts = self.actions, self.attempts
        if _conn is None:
            with self.engine.begin() as conn:
                return self.record_observation(
                    identity, attempt_id=attempt_id, state=state,
                    cumulative_filled_qty=cumulative_filled_qty,
                    authoritative=authoritative, _conn=conn,
                    _native_us_tp_pre_io=_native_us_tp_pre_io,
                    _verified_us_terminal_sell_scope=_verified_us_terminal_sell_scope,
                )
        conn = _conn
        action_row = conn.execute(
            sa.select(actions).where(actions.c.action_key == key).with_for_update()
        ).mappings().one_or_none()
        us_terminal_replay = False
        if (
            _verified_us_terminal_sell_scope is not None
            and conn.dialect.name=="postgresql"
            and actions.name=="us_execution_claims"
            and os.getenv("WSL_RUN_MARKET","").upper()=="US"
            and os.getenv("KIS_ENV")=="practice"
            and os.getenv("US_RECONCILE_COMPLETED_CLAIM_NOOP","1")=="1"
        ):
            from trader.us.execution.completed_claim_replay import claim_eligible
            us_terminal_replay = claim_eligible(
                action_row,_verified_us_terminal_sell_scope,state=state,
                observed_qty=observed_qty,authoritative=authoritative,
            )
        # The action row is already locked. For exact completed KR practice
        # PB1 SELL replay, obtain the previously separate latest-attempt and
        # other-attempt history reads from the same PostgreSQL statement that
        # locks the target attempt. The immutable history is not cached and
        # all existing validation and no-op gates below still run.
        compact_history = bool(
            action_row is not None
            and conn.dialect.name == "postgresql"
            and os.getenv("KR_RECONCILE_COMPLETED_CLAIM_HISTORY_SELECT", "1") == "1"
            and os.getenv("KR_RECONCILE_COMPLETED_CLAIM_NOOP", "1") == "1"
            and actions.name == "execution_claims"
            and str(action_row["env"]) == "practice"
            and str(action_row["market"]) == "KR"
            and str(action_row["strategy_owner"]) == "PB1"
            and str(action_row["action"]).startswith("SELL:")
            and str(action_row["action_state"]) == "SATISFIED"
            and action_row["active_attempt_id"] is None
            and state == "FILLED" and authoritative
            and observed_qty is not None
        )
        # Exact production native US_STANDARD TP CREATED -> SUBMITTED
        # callback only. Do not substitute a terminal receipt witness, a
        # previously read row or an account/strategy scope inferred from key.
        # Even if the newer attempt is still IN_FLIGHT, a stale/superseded or
        # newly uncertain attempt cannot be relabeled SUBMITTED at this gate.
        native_tp = bool(_native_us_tp_pre_io is not None and conn.dialect.name == "postgresql"
            and actions.name == "us_execution_claims"
            and os.getenv("WSL_RUN_MARKET", "").strip().upper() == "US"
            and os.getenv("KIS_ENV") == "practice")
        if native_tp and (
            action_row is None or not isinstance(identity, SemanticActionIdentity)
            or not isinstance(_native_us_tp_pre_io,dict)
            or not isinstance(_native_us_tp_pre_io.get("client_order_key"),str)
            or not _native_us_tp_pre_io["client_order_key"].strip()
            or type(_native_us_tp_pre_io.get("requested_qty")) is not int
            or _native_us_tp_pre_io["requested_qty"] < 1
            or state != "SUBMITTED" or authoritative or observed_qty is not None
            or str(action_row["env"]).lower() != "practice"
            or str(action_row["market"]).upper() != "US"
            or str(action_row["strategy_owner"]).upper() != "US_STANDARD"
            or str(action_row["action"]).lower() not in {
                 "tp1","tp2","tp3","take_profit_tp1","take_profit_tp2","take_profit_tp3"}
            or any(str(action_row[k]).strip().upper() != str(getattr(identity,k)).strip().upper()
                   for k in ("env","market","strategy_owner","action"))
            or any(str(action_row[k]).strip() != str(getattr(identity,k)).strip()
                   for k in ("account_id","trading_epoch_id","lifecycle_id"))
            or str(action_row.get("action_instance") or "") != str(identity.action_instance or "")
            or action_row.get("trade_date") != identity.trade_date
            or str(action_row["action_state"]) != "IN_FLIGHT"
            or str(action_row.get("active_attempt_id") or "") != str(attempt_id)
        ):
            raise RuntimeError("US_TP_NATIVE_SUBMIT_ACTION_FENCED")
        native_tp_compact = native_tp and os.getenv("US_TP_SUBMITTED_HISTORY_PROJECTION", "0") == "1"
        statement = sa.select(attempts)
        if native_tp_compact:
            from sqlalchemy.dialects.postgresql import array, ARRAY
            history = attempts.alias("native_tp_attempt_history")
            other = history.c.attempt_id != str(attempt_id)
            prior_valid = sa.and_(
                history.c.authoritative.is_(True),
                history.c.requested_qty>0,
                sa.or_(
                    sa.and_(history.c.attempt_state=="ABANDONED_PRE_SUBMIT",
                           sa.func.coalesce(history.c.cumulative_filled_qty,0)==0),
                    sa.and_(history.c.attempt_state.in_(("CANCELLED_ZERO_FILL","REJECTED_EXPLICIT")),
                           history.c.cumulative_filled_qty.is_not(None),
                           history.c.cumulative_filled_qty==0),
                    sa.and_(history.c.attempt_state=="CANCELLED_PARTIAL_FILL",
                           history.c.cumulative_filled_qty.is_not(None),
                           history.c.cumulative_filled_qty>0,
                           history.c.cumulative_filled_qty<history.c.requested_qty),
                )
            )
            # The action lock prevents another legitimate attempt writer
            # from reordering the history. The target attempt and complete
            # previous-attempt aggregate share an actual current snapshot.
            native_history_projection = sa.select(sa.cast(array([
                sa.func.max(history.c.attempt_no),
                sa.func.count().filter(other),
                sa.func.coalesce(sa.func.sum(
                    sa.cast(history.c.cumulative_filled_qty, sa.Numeric)
                ).filter(other), 0),
                sa.func.count().filter(other,sa.not_(prior_valid)),
                sa.func.min(history.c.attempt_no),
            ]), ARRAY(sa.Numeric))).select_from(history).where(
                history.c.action_key == key
            ).scalar_subquery()
            statement = statement.add_columns(
                native_history_projection.label("_us_tp_submit_history"),
            )
        elif compact_history:
            from sqlalchemy.dialects.postgresql import array, ARRAY
            history = attempts.alias("claim_history")
            other = history.c.attempt_id != str(attempt_id)
            # One index-scoped aggregate, no materialized history or repeated
            # scans. attempt_no is unique per action; max is equivalent to
            # the canonical latest-id ordering. COUNT includes null fills,
            # and exact numeric SUM retains the original integer arithmetic.
            history_projection = sa.select(sa.cast(array([
                sa.func.max(history.c.attempt_no),
                sa.func.count().filter(other),
                sa.func.coalesce(sa.func.sum(
                    sa.cast(history.c.cumulative_filled_qty, sa.Numeric)
                ).filter(other), 0),
            ]), ARRAY(sa.Numeric))).select_from(history).where(
                history.c.action_key == key
            ).scalar_subquery()
            statement = statement.add_columns(
                history_projection.label("_kr_attempt_history"),
            )
        attempt_row = conn.execute(statement.where(
            attempts.c.action_key == key,
            attempts.c.attempt_id == str(attempt_id),
        ).with_for_update()).mappings().one_or_none()
        if action_row is None or attempt_row is None:
            if native_tp:
                raise RuntimeError("US_TP_NATIVE_SUBMIT_ATTEMPT_FENCED")
            raise RuntimeError("execution action or submit attempt not found")
        us_history = None
        if us_terminal_replay:
            from trader.us.execution.completed_claim_replay import attempt_eligible, fresh_history
            us_terminal_replay = attempt_eligible(attempt_row,_verified_us_terminal_sell_scope)
            if us_terminal_replay:
                us_history = fresh_history(
                    conn,action_key=key,scope=_verified_us_terminal_sell_scope,
                )
        if native_tp_compact:
            native_history = attempt_row["_us_tp_submit_history"]
            if (not isinstance(native_history,(list,tuple)) or len(native_history)!=5
                    or native_history[0] is None or native_history[4] is None):
                raise RuntimeError("US_TP_NATIVE_SUBMIT_HISTORY_UNVERIFIED")
            superseded = int(native_history[0]) != int(attempt_row["attempt_no"])
        elif us_history is not None:
            superseded = us_history[0] != str(attempt_id)
        elif compact_history:
            history_projection = attempt_row["_kr_attempt_history"]
            if (not isinstance(history_projection, (list, tuple))
                    or len(history_projection) != 3
                    or history_projection[0] is None):
                raise RuntimeError("completed execution claim history not proven")
            superseded = int(history_projection[0]) != int(attempt_row["attempt_no"])
        else:
            latest_id = conn.execute(
                sa.select(attempts.c.attempt_id)
                .where(attempts.c.action_key == key)
                .order_by(attempts.c.attempt_no.desc())
                .limit(1)
            ).scalar_one()
            superseded = str(latest_id) != str(attempt_id)
        requested = int(attempt_row["requested_qty"])
        previous = attempt_row["cumulative_filled_qty"]
        if native_tp and (
            superseded or int(attempt_row["attempt_no"])<1
            or str(attempt_row["attempt_state"]) != "CREATED"
            or attempt_row.get("authoritative") is not False
            or previous not in (None,0)
            or str(attempt_row.get("client_order_key") or "") != _native_us_tp_pre_io["client_order_key"]
            or requested != _native_us_tp_pre_io["requested_qty"]
        ):
            raise RuntimeError("US_TP_NATIVE_SUBMIT_ATTEMPT_FENCED")
        if observed_qty is not None and observed_qty > requested:
            raise ValueError("cumulative fill quantity exceeds submitted quantity")
        if state == "REJECTED_EXPLICIT" and authoritative and observed_qty is None:
            observed_qty = 0
        if observed_qty is not None and previous is not None:
            observed_qty = max(int(previous), observed_qty)
        elif observed_qty is None:
            observed_qty = previous
        if state in {"CANCELLED_ZERO_FILL", "CANCELLED_PARTIAL_FILL"}:
            state = "CANCELLED"

        # Old ACK/OPEN observations must never resurrect a terminal attempt.
        terminal_attempt = str(attempt_row["attempt_state"] or "") in {
            "FILLED", "CANCELLED_ZERO_FILL", "CANCELLED_PARTIAL_FILL",
            "REJECTED_EXPLICIT", "ABANDONED_PRE_SUBMIT",
        }
        prior_filled = None if previous is None else int(previous)
        is_new_fill = (
            observed_qty is not None
            and (prior_filled is None or observed_qty > prior_filled)
        )
        if str(action_row["action_state"]) == "SUPERSEDED":
            # A closed-lifecycle cancellation of intent is not a fill.
            # Replayed rejection/ACK must not reopen it; contradictory late
            # authoritative economics must be escalated, not silently ignored.
            if not (authoritative and is_new_fill and observed_qty > 0):
                return self._snapshot(action_row)
            superseded = True

        if superseded:
            # Keep the immutable Attempt and its fills, not its obsolete state
            # transitions.  An old observation may only change economic truth
            # when the broker has *authoritatively* increased cumulative fill.
            if not (authoritative and is_new_fill and observed_qty > 0):
                return self._snapshot(action_row)
            if str(attempt_row["attempt_state"] or "") == "ABANDONED_PRE_SUBMIT":
                raise RuntimeError("broker fill contradicts proven pre-submit abort")
            if terminal_attempt:
                attempt_state = str(attempt_row["attempt_state"])
                if attempt_state.startswith("CANCELLED_"):
                    attempt_state = "CANCELLED_PARTIAL_FILL"
            else:
                attempt_state = "FILLED" if observed_qty == requested else "PARTIALLY_FILLED"
        else:
            # A terminal observation cannot be regressed by a late ACK/OPEN.
            if terminal_attempt and state in {
                "CREATED", "SUBMITTED", "ACKED", "UNRESOLVED",
                "RECONCILE_ERROR", "PARTIALLY_FILLED",
            } and not (authoritative and is_new_fill and observed_qty > 0):
                return self._snapshot(action_row)
            attempt_state = state

        # Every attempt is a separate broker order.  The historic
        # filled_qty_before_attempt is a snapshot, NOT a live rollup; using
        # it after a late old fill loses economic quantity.
        if native_tp_compact:
            has_other_attempts = int(native_history[1]) != 0
            known_other = int(native_history[2])
            native_bad = int(native_history[3])
            native_history_contiguous = (int(native_history[4])==1
                    and int(native_history[1])==int(attempt_row["attempt_no"])-1)
        elif native_tp:
            previous_rows = conn.execute(
                sa.select(attempts.c.attempt_no, attempts.c.attempt_state, attempts.c.authoritative,
                          attempts.c.requested_qty, attempts.c.cumulative_filled_qty)
                .where(attempts.c.action_key == key, attempts.c.attempt_id != str(attempt_id))
            ).mappings().all()
            has_other_attempts = bool(previous_rows)
            known_other = sum(int(p["cumulative_filled_qty"]) for p in previous_rows
                              if p["cumulative_filled_qty"] is not None)
            def safe_prior(p):
                if p["authoritative"] is not True or int(p["requested_qty"])<1:
                    return False
                qty = p["cumulative_filled_qty"]
                kind = p["attempt_state"]
                return (
                    (kind == "ABANDONED_PRE_SUBMIT" and qty in (0,None))
                    or (kind in {"CANCELLED_ZERO_FILL","REJECTED_EXPLICIT"} and qty==0)
                    or (kind == "CANCELLED_PARTIAL_FILL" and qty is not None
                        and 0 < int(qty) < int(p["requested_qty"]))
                )
            native_bad = sum(not safe_prior(p) for p in previous_rows)
            prior_ordinals=sorted(int(p["attempt_no"]) for p in previous_rows)
            native_history_contiguous = (len(prior_ordinals)==int(attempt_row["attempt_no"])-1
                    and all(no==index for index,no in enumerate(prior_ordinals,1)))
        elif us_history is not None:
            has_other_attempts, known_other = us_history[1], us_history[2]
        elif compact_history:
            has_other_attempts = int(history_projection[1]) != 0
            known_other = int(history_projection[2])
        else:
            previous_attempts = conn.execute(
                sa.select(attempts.c.cumulative_filled_qty)
                .where(
                    attempts.c.action_key == key,
                    attempts.c.attempt_id != str(attempt_id),
                )
            ).scalars().all()
            has_other_attempts = bool(previous_attempts)
            known_other = sum(int(qty) for qty in previous_attempts if qty is not None)
        if native_tp and (
            native_bad != 0 or not native_history_contiguous
            or known_other != int(action_row["filled_qty_before_attempt"])
            or int(action_row["target_qty"])-known_other != requested
        ):
            raise RuntimeError("US_TP_NATIVE_SUBMIT_PRIOR_HISTORY_FENCED")
        total = None if observed_qty is None else known_other + observed_qty
        target = int(action_row["target_qty"])
        overfilled = total is not None and total > target
        # Never hide an action overfill by max(0, target-total).  A fence is
        # required until the original orders and reserves are reconciled.
        remaining = None if total is None or overfilled else target - total
        action_state = "IN_FLIGHT"
        active_attempt_id: str | None = str(attempt_id)
        if state in {"CREATED", "SUBMITTED", "ACKED", "UNRESOLVED", "RECONCILE_ERROR"}:
            action_state = "UNCERTAIN" if state in {"UNRESOLVED", "RECONCILE_ERROR"} else "IN_FLIGHT"
        elif state == "PARTIALLY_FILLED":
            action_state = "PARTIALLY_SATISFIED"
        elif state == "FILLED":
            action_state = "SATISFIED" if remaining == 0 else "PARTIALLY_SATISFIED"
            active_attempt_id = None
        elif state == "REJECTED_EXPLICIT":
            if authoritative and observed_qty == 0:
                action_state = "RETRYABLE" if total == 0 else "PARTIALLY_SATISFIED"
                active_attempt_id = None
            else:
                action_state = "UNCERTAIN"
        elif state == "CANCELLED":
            if authoritative and observed_qty is not None:
                action_state = (
                    "SATISFIED" if remaining == 0
                    else "RETRYABLE" if total == 0
                    else "PARTIALLY_SATISFIED"
                )
                active_attempt_id = None
                attempt_state = "CANCELLED_ZERO_FILL" if observed_qty == 0 else "CANCELLED_PARTIAL_FILL"
            else:
                action_state = "UNCERTAIN"

        if superseded:
            # Another Attempt might already have reached KIS.  Never release
            # its live claim or auto-offset shares merely because an earlier
            # order reported a delayed fill.
            active_attempt_id = action_row["active_attempt_id"]
            action_state = "UNCERTAIN" if active_attempt_id else (
                "SATISFIED" if remaining == 0 else "UNCERTAIN"
            )
        if str(action_row["action_state"]) == "SUPERSEDED":
            # A new authoritative fill after economic closure contradicts
            # the prior closure proof, even if it exactly matches the target.
            action_state = "UNCERTAIN"
            active_attempt_id = action_row["active_attempt_id"]
            self._record_conflict(conn, key)
        if overfilled:
            action_state = "UNCERTAIN"
            active_attempt_id = action_row["active_attempt_id"]
        if terminal_attempt and not superseded and state == "PARTIALLY_FILLED":
            attempt_state = str(attempt_row["attempt_state"])

        # This is intentionally narrower than general observation deduplication.
        # Only a single exact authoritative KR practice PB1 SELL completion
        # can retain its original state-change timestamps. All validation,
        # action/attempt locks and cumulative history checks above still run.
        if (
            os.getenv("KR_RECONCILE_COMPLETED_CLAIM_NOOP", "1") == "1"
            and actions.name == "execution_claims"
            and str(action_row["env"]) == "practice"
            and str(action_row["market"]) == "KR"
            and str(action_row["strategy_owner"]) == "PB1"
            and str(action_row["action"]).startswith("SELL:")
            and not superseded and not has_other_attempts and not overfilled
            and state == attempt_state == str(attempt_row["attempt_state"]) == "FILLED"
            and authoritative and bool(attempt_row["authoritative"])
            and cumulative_filled_qty is not None
            and int(cumulative_filled_qty) == observed_qty == previous == requested == target
            and total == action_row["cumulative_filled_qty"] == target
            and remaining == action_row["remaining_target_qty"] == 0
            and action_state == action_row["action_state"] == "SATISFIED"
            and active_attempt_id is None and action_row["active_attempt_id"] is None
        ):
            return self._snapshot(action_row)

        # Native US TP replay may retain prior durable claim state only after
        # the actual fill/TP transaction has verified same receipt scope, and
        # all earlier attempts have exact no-HTTP evidence. Do not use the
        # generic history SUM(NULL)=0 as no-send proof.
        if (
            us_history is not None and us_history[3]
            and not superseded and not overfilled
            and state == attempt_state == str(attempt_row["attempt_state"]) == "FILLED"
            and authoritative and bool(attempt_row["authoritative"])
            and cumulative_filled_qty is not None
            and int(cumulative_filled_qty) == observed_qty == previous == requested == target
            and total == action_row["cumulative_filled_qty"] == target
            and remaining == action_row["remaining_target_qty"] == 0
            and action_state == action_row["action_state"] == "SATISFIED"
            and active_attempt_id is None and action_row["active_attempt_id"] is None
        ):
            return self._snapshot(action_row)

        conn.execute(
            sa.update(attempts)
            .where(attempts.c.attempt_id == str(attempt_id))
            .values(
                cumulative_filled_qty=observed_qty,
                attempt_state=attempt_state,
                authoritative=bool(authoritative or attempt_row["authoritative"]),
                updated_at=datetime.now(timezone.utc),
            )
        )
        conn.execute(
            sa.update(actions)
            .where(actions.c.action_key == key)
            .values(
                cumulative_filled_qty=total,
                remaining_target_qty=remaining,
                active_attempt_id=active_attempt_id,
                action_state=action_state,
                updated_at=datetime.now(timezone.utc),
            )
        )
        updated_row = conn.execute(
            sa.select(actions).where(actions.c.action_key == key)
        ).mappings().one()
        return self._snapshot(updated_row)

    def release_before_submit(
        self, identity: SemanticActionIdentity | str, *, attempt_id: str,
    ) -> None:
        key = identity.action_key if isinstance(identity, SemanticActionIdentity) else str(identity)
        with self.engine.begin() as conn:
            result = conn.execute(
                sa.update(self.actions)
                .where(
                    self.actions.c.action_key == key,
                    self.actions.c.active_attempt_id == str(attempt_id),
                    self.actions.c.action_state == "IN_FLIGHT",
                )
                .values(
                    active_attempt_id=None,
                    action_state="OPEN",
                    cumulative_filled_qty=self.actions.c.filled_qty_before_attempt,
                    remaining_target_qty=(
                        self.actions.c.target_qty - self.actions.c.filled_qty_before_attempt
                    ),
                    updated_at=datetime.now(timezone.utc),
                )
            )
            if result.rowcount != 1:
                raise RuntimeError("execution claim could not be released before submit")
            conn.execute(
                sa.update(self.attempts)
                .where(self.attempts.c.attempt_id == str(attempt_id))
                .values(
                    attempt_state="ABANDONED_PRE_SUBMIT",
                    authoritative=True,
                    updated_at=datetime.now(timezone.utc),
                )
            )

    @staticmethod
    def _action_key(identity: SemanticActionIdentity | str) -> str:
        return identity.action_key if isinstance(identity, SemanticActionIdentity) else str(identity)

    def find_retryable_action(
        self,
        identity: SemanticActionIdentity,
        *,
        action_prefix: str,
    ) -> str | None:
        retryable = self.find_retryable_action_instance(
            identity,
            action_prefix=action_prefix,
        )
        return retryable[0] if retryable is not None else None

    def find_retryable_action_instance(
        self,
        identity: SemanticActionIdentity,
        *,
        action_prefix: str,
    ) -> tuple[str, str | None] | None:
        prefix = str(action_prefix or "").strip().upper()
        if not prefix:
            raise ValueError("retryable action lookup requires an action prefix")
        with self.engine.connect() as conn:
            row = conn.execute(
                sa.select(
                    self.actions.c.action,
                    self.actions.c.action_instance,
                )
                .where(
                    self.actions.c.env == identity.env.strip().lower(),
                    self.actions.c.account_id == identity.account_id.strip(),
                    self.actions.c.market == identity.market.strip().upper(),
                    self.actions.c.trading_epoch_id == identity.trading_epoch_id.strip(),
                    self.actions.c.strategy_owner == identity.strategy_owner.strip().upper(),
                    self.actions.c.lifecycle_id == identity.lifecycle_id.strip(),
                    sa.or_(
                        self.actions.c.action == prefix,
                        sa.func.substr(self.actions.c.action, 1, len(prefix) + 1)
                        == f"{prefix}:",
                    ),
                    self.actions.c.action_state.in_(
                        ("OPEN", "RETRYABLE", "PARTIALLY_SATISFIED")
                    ),
                    self.actions.c.active_attempt_id.is_(None),
                )
                .order_by(self.actions.c.updated_at.desc())
                .limit(1)
            ).one_or_none()
        if row is None:
            return None
        return (
            str(row.action),
            str(row.action_instance) if row.action_instance is not None else None,
        )

    def get(self, identity: SemanticActionIdentity | str) -> ExecutionClaimSnapshot:
        key = self._action_key(identity)
        with self.engine.connect() as conn:
            row = conn.execute(
                sa.select(self.actions).where(self.actions.c.action_key == key)
            ).mappings().one_or_none()
        if row is None:
            raise RuntimeError("semantic action not found")
        return self._snapshot(row)

    def get_if_exists(
        self, identity: SemanticActionIdentity | str,
    ) -> ExecutionClaimSnapshot | None:
        key = self._action_key(identity)
        with self.engine.connect() as conn:
            row = conn.execute(
                sa.select(self.actions).where(self.actions.c.action_key == key)
            ).mappings().one_or_none()
        return self._snapshot(row) if row is not None else None

    @staticmethod
    def _snapshot(row: Any) -> ExecutionClaimSnapshot:
        return ExecutionClaimSnapshot(
            action_key=str(row["action_key"]),
            action_state=str(row["action_state"]),
            target_qty=int(row["target_qty"]),
            cumulative_filled_qty=(
                None if row["cumulative_filled_qty"] is None else int(row["cumulative_filled_qty"])
            ),
            remaining_target_qty=(
                None if row["remaining_target_qty"] is None else int(row["remaining_target_qty"])
            ),
            active_attempt_id=row["active_attempt_id"],
            trade_date=row["trade_date"],
            action_instance=row["action_instance"],
        )

    def find_attempt_for_client_order_key(
        self,
        client_order_key: str,
        *,
        env: str | None = None,
        account_id: str | None = None,
        market: str | None = None,
        trading_epoch_id: str | None = None,
        _conn: Any = None,
    ) -> tuple[str, str] | None:
        filters = [
            self.attempts.c.client_order_key == str(client_order_key),
        ]
        for field, value, normalize in (
            (self.actions.c.env, env, str.lower),
            (self.actions.c.account_id, account_id, str),
            (self.actions.c.market, market, str.upper),
            (self.actions.c.trading_epoch_id, trading_epoch_id, str),
        ):
            if value is not None:
                filters.append(field == normalize(str(value).strip()))
        if _conn is None:
            with self.engine.connect() as conn:
                row = conn.execute(
                    sa.select(self.attempts.c.action_key, self.attempts.c.attempt_id)
                    .join(self.actions, self.actions.c.action_key == self.attempts.c.action_key)
                    .where(*filters)
                    .order_by(self.attempts.c.attempt_no.desc())
                    .limit(1)
                ).first()
        else:
            row = _conn.execute(
                sa.select(self.attempts.c.action_key, self.attempts.c.attempt_id)
                .join(self.actions, self.actions.c.action_key == self.attempts.c.action_key)
                .where(*filters)
                .order_by(self.attempts.c.attempt_no.desc())
                .limit(1)
            ).first()
        return (str(row[0]), str(row[1])) if row else None

    def active_attempts(
        self,
        *,
        env: str | None = None,
        account_id: str | None = None,
        market: str | None = None,
        trading_epoch_id: str | None = None,
        strategy_owner: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return persisted active attempts for recovery; this does not create a fence."""
        stmt = (
            sa.select(
                self.actions.c.action_key,
                self.actions.c.env,
                self.actions.c.account_id,
                self.actions.c.market,
                self.actions.c.trading_epoch_id,
                *(
                    [self.actions.c.portfolio_epoch_id,
                     self.actions.c.position_cycle_id]
                    if "portfolio_epoch_id" in self.actions.c else []
                ),
                self.actions.c.strategy_owner,
                self.actions.c.lifecycle_id,
                self.actions.c.action,
                self.actions.c.trade_date,
                self.actions.c.cumulative_filled_qty,
                self.actions.c.active_attempt_id,
                self.attempts.c.requested_qty,
                self.attempts.c.client_order_key,
                self.attempts.c.attempt_state,
            )
            .join(
                self.attempts,
                sa.and_(
                    self.attempts.c.action_key == self.actions.c.action_key,
                    self.attempts.c.attempt_id == self.actions.c.active_attempt_id,
                ),
            )
            .where(self.actions.c.active_attempt_id.is_not(None))
        )
        for field, value, normalize in (
            (self.actions.c.env, env, str.lower),
            (self.actions.c.account_id, account_id, str),
            (self.actions.c.market, market, str.upper),
            (self.actions.c.trading_epoch_id, trading_epoch_id, str),
            (self.actions.c.strategy_owner, strategy_owner, str.upper),
        ):
            if value is not None:
                stmt = stmt.where(field == normalize(str(value).strip()))
        with self.engine.connect() as conn:
            return [dict(row) for row in conn.execute(stmt).mappings().all()]

    def health(
        self,
        *,
        env: str | None = None,
        account_id: str | None = None,
        market: str | None = None,
        trading_epoch_id: str | None = None,
        strategy_owner: str | None = None,
        trade_date: date | str | None = None,
    ) -> dict[str, int]:
        """Durable unresolved safety totals plus optional source-date breakdown.

        Source dates identify the originating claim, NOT when a conflict
        occurred. Historical counts remain in the original fatal totals.
        """
        filters = []
        for field, value, normalize in (
            (self.actions.c.env, env, str.lower),
            (self.actions.c.account_id, account_id, str),
            (self.actions.c.market, market, str.upper),
            (self.actions.c.trading_epoch_id, trading_epoch_id, str),
            (self.actions.c.strategy_owner, strategy_owner, str.upper),
        ):
            if value is not None:
                filters.append(field == normalize(str(value).strip()))
        unresolved = sa.or_(
            self.actions.c.action_state.in_(("IN_FLIGHT", "UNCERTAIN")),
            self.actions.c.active_attempt_id.is_not(None),
        )
        aggregates = [
            sa.func.sum(sa.case((unresolved, 1), else_=0)),
            sa.func.sum(self.actions.c.claim_conflicts),
        ]
        breakdown_labels = []
        if trade_date is not None:
            day = (trade_date if isinstance(trade_date, date)
                   else date.fromisoformat(str(trade_date)[:10]))
            origin = self.actions.c.trade_date
            groups = (
                ("current", origin == day),
                ("prior", origin < day),
                ("other_or_unknown", sa.or_(origin.is_(None), origin > day)),
            )
            for label, predicate in groups:
                aggregates.append(sa.func.sum(
                    sa.case((sa.and_(unresolved, predicate), 1), else_=0)
                ))
                breakdown_labels.append("unresolved_source_date_" + label)
                aggregates.append(sa.func.sum(
                    sa.case((predicate, self.actions.c.claim_conflicts), else_=0)
                ))
                breakdown_labels.append("claim_conflicts_source_date_" + label)
        with self.engine.connect() as conn:
            values = conn.execute(sa.select(*aggregates).where(*filters)).one()
        result = {
            "unresolved_execution_actions": int(values[0] or 0),
            "execution_claim_conflicts": int(values[1] or 0),
        }
        for index, label in enumerate(breakdown_labels, 2):
            result[label] = int(values[index] or 0)
        return result
