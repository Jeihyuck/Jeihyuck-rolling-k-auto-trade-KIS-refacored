from __future__ import annotations

import json
import logging
import os
from dataclasses import asdict, replace
from datetime import date, datetime, timedelta, timezone
from typing import Any

from sqlalchemy import text

from trader.db.engine import get_engine

from .models import InfiniteState, Status

logger = logging.getLogger(__name__)

_PENDING = {"INTENT", "SUBMITTED", "ACK", "PENDING", "PARTIALLY_FILLED", "RECONCILE_PENDING", "ACK_DB_FAILED"}


class StateCorruptionError(RuntimeError):
    pass


class InfiniteRepository:
    """TQQQ metadata access using the shared PostgreSQL engine only."""

    def __init__(self, engine=None):
        self.engine = engine or get_engine()

    def _epoch_id(self, bind=None, *, required: bool | None = None) -> str | None:
        from trader.us.db.repos import _active_us_epoch
        return _active_us_epoch(bind or self.engine, required=required)

    def ensure_schema(self) -> None:
        """Lightweight runtime readiness probe; migrations never run in a tick."""
        with self.engine.connect() as conn:
            exists = conn.execute(text("SELECT to_regclass('public.us_tqqq_infinite_state')")).scalar()
        if not exists:
            raise RuntimeError("TQQQ Infinite state table unavailable")
        logger.info("[TQQQ_INF][DB] status=READY table=us_tqqq_infinite_state")

    def load_state(self, strategy_id: str = "TQQQ_INFINITE_V3", symbol: str = "TQQQ") -> InfiniteState | None:
        try:
            with self.engine.connect() as conn:
                epoch_id = self._epoch_id(conn)
                if epoch_id:
                    row = conn.execute(text("""
                        SELECT * FROM us_tqqq_infinite_state
                        WHERE trading_epoch_id=:epoch_id
                          AND strategy_id=:strategy_id AND symbol=:symbol
                    """), {"epoch_id": epoch_id, "strategy_id": strategy_id, "symbol": symbol}).mappings().first()
                else:
                    row = conn.execute(text("""
                        SELECT * FROM us_tqqq_infinite_state
                        WHERE strategy_id=:strategy_id AND symbol=:symbol
                    """), {"strategy_id": strategy_id, "symbol": symbol}).mappings().first()
            if row is None:
                return None
            metadata = row.get("metadata") or {}
            if isinstance(metadata, str):
                metadata = json.loads(metadata)
            state = InfiniteState(
                strategy_id=row["strategy_id"], symbol=row["symbol"], cycle_id=row.get("cycle_id"),
                cycle_start_date=row.get("cycle_start_date"), cycle_complete_date=row.get("cycle_complete_date"),
                anchor_price=float(row["anchor_price"]) if row.get("anchor_price") is not None else None,
                core_filled_notional=float(row.get("core_filled_notional") or 0),
                reserve_filled_notional=float(row.get("reserve_filled_notional") or 0),
                last_buy_date=row.get("last_buy_date"), last_exit_date=row.get("last_exit_date"),
                market_crash_streak=int(row.get("market_crash_streak") or 0),
                material_market_crash=bool(row.get("material_market_crash")),
                reserve_unlocked=bool(row.get("reserve_unlocked")),
                cycle_age_trading_days=int(row.get("cycle_age_trading_days") or 0),
                status=Status(str(row.get("status"))), metadata=metadata, version=int(row.get("version") or 1),
            )
            return state.validate()
        except Exception as exc:
            raise StateCorruptionError(str(exc)) from exc

    def save_state(self, state: InfiniteState) -> None:
        state.validate()
        payload = asdict(state)
        payload["status"] = state.status.value
        with self.engine.begin() as conn:
            epoch_id = self._epoch_id(conn)
            if epoch_id:
                payload["trading_epoch_id"] = epoch_id
                payload["metadata"] = json.dumps({**state.metadata, "trading_epoch_id": epoch_id}, default=str)
                sql = """
                    INSERT INTO us_tqqq_infinite_state (
                        trading_epoch_id,strategy_id,symbol,cycle_id,cycle_start_date,cycle_complete_date,anchor_price,
                        core_filled_notional,reserve_filled_notional,last_buy_date,last_exit_date,
                        market_crash_streak,material_market_crash,reserve_unlocked,cycle_age_trading_days,
                        status,metadata,version,updated_at
                    ) VALUES (
                        :trading_epoch_id,:strategy_id,:symbol,:cycle_id,:cycle_start_date,:cycle_complete_date,:anchor_price,
                        :core_filled_notional,:reserve_filled_notional,:last_buy_date,:last_exit_date,
                        :market_crash_streak,:material_market_crash,:reserve_unlocked,:cycle_age_trading_days,
                        :status,CAST(:metadata AS jsonb),:version,NOW()
                    ) ON CONFLICT (trading_epoch_id,strategy_id,symbol) DO UPDATE SET
                        cycle_id=EXCLUDED.cycle_id,cycle_start_date=EXCLUDED.cycle_start_date,
                        cycle_complete_date=EXCLUDED.cycle_complete_date,anchor_price=EXCLUDED.anchor_price,
                        core_filled_notional=EXCLUDED.core_filled_notional,
                        reserve_filled_notional=EXCLUDED.reserve_filled_notional,last_buy_date=EXCLUDED.last_buy_date,
                        last_exit_date=EXCLUDED.last_exit_date,market_crash_streak=EXCLUDED.market_crash_streak,
                        material_market_crash=EXCLUDED.material_market_crash,reserve_unlocked=EXCLUDED.reserve_unlocked,
                        cycle_age_trading_days=EXCLUDED.cycle_age_trading_days,status=EXCLUDED.status,
                        metadata=EXCLUDED.metadata,version=us_tqqq_infinite_state.version+1,updated_at=NOW()
                    WHERE us_tqqq_infinite_state.version = EXCLUDED.version
                      AND (
                        us_tqqq_infinite_state.cycle_id IS NOT DISTINCT FROM EXCLUDED.cycle_id
                        OR (us_tqqq_infinite_state.status='COMPLETE' AND EXCLUDED.status='READY')
                        OR (us_tqqq_infinite_state.status='READY'
                            AND us_tqqq_infinite_state.cycle_id IS NULL
                            AND EXCLUDED.status='READY' AND EXCLUDED.cycle_id IS NOT NULL)
                      )
                      AND NOT (
                        us_tqqq_infinite_state.status='ACTIVE' AND EXCLUDED.status='READY'
                      )
                    RETURNING version
                """
            else:
                payload["metadata"] = json.dumps(state.metadata, default=str)
                sql = """
                    INSERT INTO us_tqqq_infinite_state (
                        strategy_id,symbol,cycle_id,cycle_start_date,cycle_complete_date,anchor_price,
                        core_filled_notional,reserve_filled_notional,last_buy_date,last_exit_date,
                        market_crash_streak,material_market_crash,reserve_unlocked,cycle_age_trading_days,
                        status,metadata,version,updated_at
                    ) VALUES (
                        :strategy_id,:symbol,:cycle_id,:cycle_start_date,:cycle_complete_date,:anchor_price,
                        :core_filled_notional,:reserve_filled_notional,:last_buy_date,:last_exit_date,
                        :market_crash_streak,:material_market_crash,:reserve_unlocked,:cycle_age_trading_days,
                        :status,CAST(:metadata AS jsonb),:version,NOW()
                    ) ON CONFLICT (strategy_id,symbol) DO UPDATE SET
                        cycle_id=EXCLUDED.cycle_id,cycle_start_date=EXCLUDED.cycle_start_date,
                        cycle_complete_date=EXCLUDED.cycle_complete_date,anchor_price=EXCLUDED.anchor_price,
                        core_filled_notional=EXCLUDED.core_filled_notional,
                        reserve_filled_notional=EXCLUDED.reserve_filled_notional,last_buy_date=EXCLUDED.last_buy_date,
                        last_exit_date=EXCLUDED.last_exit_date,market_crash_streak=EXCLUDED.market_crash_streak,
                        material_market_crash=EXCLUDED.material_market_crash,reserve_unlocked=EXCLUDED.reserve_unlocked,
                        cycle_age_trading_days=EXCLUDED.cycle_age_trading_days,status=EXCLUDED.status,
                        metadata=EXCLUDED.metadata,version=us_tqqq_infinite_state.version+1,updated_at=NOW()
                    WHERE us_tqqq_infinite_state.version = EXCLUDED.version
                      AND (
                        us_tqqq_infinite_state.cycle_id IS NOT DISTINCT FROM EXCLUDED.cycle_id
                        OR (us_tqqq_infinite_state.status='COMPLETE' AND EXCLUDED.status='READY')
                        OR (us_tqqq_infinite_state.status='READY'
                            AND us_tqqq_infinite_state.cycle_id IS NULL
                            AND EXCLUDED.status='READY' AND EXCLUDED.cycle_id IS NOT NULL)
                      )
                      AND NOT (
                        us_tqqq_infinite_state.status='ACTIVE' AND EXCLUDED.status='READY'
                      )
                    RETURNING version
                """
            saved_version = conn.execute(text(sql), payload).scalar_one_or_none()
            if saved_version is None:
                raise StateCorruptionError("TQQQ_INFINITE_STALE_VERSION_OR_CYCLE")
            # The state object is the optimistic-concurrency token used by
            # subsequent replace(state, ...) calls within this same tick.
            # Commit the new version only after PostgreSQL confirms the write.
        object.__setattr__(state, "version", int(saved_version))

    def pending_sides(self, trade_date: date, symbol: str = "TQQQ") -> tuple[bool, bool]:
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            sql = "SELECT side,status FROM us_orders WHERE trade_date=:trade_date AND symbol=:symbol"
            params = {"trade_date": trade_date, "symbol": symbol}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            rows = conn.execute(text(sql), params).mappings()
            sides = {str(r["side"]).upper() for r in rows if str(r["status"]).upper() in _PENDING}
        return "BUY" in sides, "SELL" in sides

    def load_open_order_sides(self, *, symbol: str, cycle_id: str) -> set[str]:
        """Fresh bounded projection for the canonical sleeve's pending-side fence.

        Only the current practice TQQQ cycle with resolved account epoch uses
        the projection. Identical status, symbol, epoch and existing LIKE
        prefix predicates are retained; no readiness or pending-order cache.
        Full rows remain available to reconciliation and cancellation.
        """
        if (os.getenv("KIS_ENV", "").strip().lower() == "practice"
                and os.getenv("US_TQQQ_OPEN_ORDER_SIDE_PROJECTION", "1") == "1"
                and symbol == "TQQQ" and bool(cycle_id)):
            rows = self._load_open_order_rows(symbol=symbol, cycle_id=cycle_id, sides_only=True)
        else:
            rows = self.load_open_orders(symbol=symbol, cycle_id=cycle_id)
        return {str(row.get("side") or "").upper() for row in rows}

    def load_open_orders(self, *, symbol: str, cycle_id: str, side: str | None = None) -> list[dict]:
        """Load unresolved orders only for this Infinite cycle."""
        return self._load_open_order_rows(symbol=symbol, cycle_id=cycle_id, side=side)

    def _load_open_order_rows(self, *, symbol: str, cycle_id: str,
                              side: str | None = None, sides_only: bool = False) -> list[dict]:
        # Both projections share the existing predicates. An unresolved epoch
        # retains the full-row path without making another epoch lookup.
        params = {"symbol": symbol, "cycle_prefix": f"TQQQ_INF_V3:{cycle_id}:%"}
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            projection = "DISTINCT side" if sides_only and epoch_id else "*"
            sql = f"""
                SELECT {projection} FROM us_orders
                WHERE symbol=:symbol AND client_order_key LIKE :cycle_prefix
                  AND status IN ('INTENT','SUBMITTED','ACK','OPEN','PENDING',
                                 'PARTIALLY_FILLED','RECONCILE_PENDING','ACK_DB_FAILED')
            """
            if side is not None:
                sql += " AND side=:side"
                params["side"] = str(side).upper()
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            return [dict(row) for row in conn.execute(text(sql), params).mappings().all()]

    def load_order_lifecycle_state(self, order: dict) -> dict | None:
        """Re-read the exact durable order row after an ambiguous persistence exception."""
        trade_date = str(order.get("trade_date") or "")
        key = str(order.get("client_order_key") or "")
        if not trade_date or not key:
            return None
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            sql = """
                SELECT * FROM us_orders
                WHERE trade_date=CAST(:trade_date AS date)
                  AND client_order_key=:key
                  AND symbol='TQQQ' AND side='BUY'
            """
            params = {"trade_date": trade_date, "key": key}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            row = conn.execute(text(sql), params).mappings().first()
        return dict(row) if row is not None else None

    def load_expired_open_buy_orders(self, *, now: datetime, ttl_seconds: int,
                                     symbol: str = "TQQQ") -> list[dict]:
        """Return only this sleeve's unresolved BUYs whose broker TTL elapsed."""
        cutoff = now - timedelta(seconds=max(0, int(ttl_seconds)))
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            sql = """
                SELECT * FROM us_orders
                WHERE symbol=:symbol AND side='BUY'
                  AND client_order_key LIKE 'TQQQ_INF_V3:%'
                  AND status IN ('INTENT','SUBMITTED','ACK','OPEN','PENDING',
                                 'PARTIALLY_FILLED','RECONCILE_PENDING','ACK_DB_FAILED')
                  AND created_at <= :cutoff
            """
            params = {"symbol": symbol, "cutoff": cutoff}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            sql += " ORDER BY created_at ASC"
            rows = conn.execute(text(sql), params).mappings().all()
        return [dict(row) for row in rows]

    def load_cancelled_uncertain_buy_orders(
        self, *, symbol: str = "TQQQ", limit: int = 5,
    ) -> list[dict]:
        """Find terminal local orders whose exact durable claim is still active.

        A cancelled order drops out of the regular pending-order TTL scan.
        Without this query a failed claim update can fence the sleeve forever.
        This is read-only; no stale claim is released without fresh KIS proof.
        """
        if symbol.upper() != "TQQQ":
            raise ValueError("cancelled claim recovery is TQQQ owner scoped")
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            sql = """
                SELECT o.* FROM us_orders o
                JOIN us_execution_claims a
                  ON a.action_key = o.meta->>'execution_action_key'
                 AND a.active_attempt_id = o.meta->>'submit_attempt_id'
                 AND a.trade_date = o.trade_date
                 AND a.env = o.env
                 AND a.trading_epoch_id = o.trading_epoch_id
                 AND a.strategy_owner = 'TQQQ_INFINITE'
                 AND a.market = 'US'
                WHERE o.symbol=:symbol AND o.side='BUY'
                  AND o.status='CANCELLED'
                  AND o.client_order_key LIKE 'TQQQ_INF_V3:%'
                  AND a.action_state='UNCERTAIN'
            """
            params = {"symbol": symbol.upper(), "limit": min(max(1, int(limit)), 20)}
            if epoch_id:
                sql += " AND o.trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            sql += " ORDER BY o.updated_at ASC LIMIT :limit"
            rows = conn.execute(text(sql), params).mappings().all()
        return [dict(row) for row in rows]

    def mark_ttl_cancel_requested(self, order: dict, *, requested_at: datetime,
                                   cancel_result: dict | None = None) -> None:
        """Journal a cancel request without treating its acknowledgement as terminal."""
        key = str(order.get("client_order_key") or "")
        trade_date = str(order.get("trade_date") or "")
        if not key or not trade_date:
            raise ValueError("TTL cancel request requires original order identity")
        patch = json.dumps({
            "tqqq_ttl_cancel_requested_at": requested_at.isoformat(),
            "tqqq_ttl_cancel_order_no": str(order.get("order_no") or ""),
            "tqqq_ttl_cancel_result": cancel_result or {},
        }, default=str)
        with self.engine.begin() as conn:
            epoch_id = self._epoch_id(conn)
            sql = """UPDATE us_orders
                SET meta=COALESCE(meta, '{}'::jsonb) || CAST(:patch AS jsonb), updated_at=NOW()
                WHERE trade_date=:trade_date AND client_order_key=:key"""
            params = {"patch": patch, "trade_date": trade_date, "key": key}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            conn.execute(text(sql), params)

    def mark_ttl_unresolved_escalated(self, order: dict, *, escalated_at: datetime, unresolved_age_sec: float) -> None:
        """Persist a manual-reconcile RED marker without changing broker/order status."""
        key = str(order.get("client_order_key") or "")
        trade_date = str(order.get("trade_date") or "")
        if not key or not trade_date:
            raise ValueError("TTL unresolved escalation requires original order identity")
        patch = json.dumps({
            "tqqq_ttl_unresolved_escalated_at": escalated_at.isoformat(),
            "tqqq_ttl_unresolved_age_sec": float(unresolved_age_sec),
            "manual_reconcile_required": True,
            "manual_reconcile_reason": "TQQQ_TTL_UNRESOLVED_AFTER_CANCEL",
        }, default=str)
        with self.engine.begin() as conn:
            epoch_id = self._epoch_id(conn)
            sql = """UPDATE us_orders
                SET meta=COALESCE(meta, '{}'::jsonb) || CAST(:patch AS jsonb), updated_at=NOW()
                WHERE trade_date=:trade_date AND client_order_key=:key"""
            params = {"patch": patch, "trade_date": trade_date, "key": key}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            conn.execute(text(sql), params)

    def apply_ttl_terminal_observation(self, order: dict, observation: dict) -> dict:
        """Persist only broker-confirmed terminal truth for the original order."""
        from trader.us.db.repos import apply_broker_order_observation
        from trader.us.utils.order_no import normalize_us_order_no

        status = str(observation.get("status") or "").upper().replace("CANCELED", "CANCELLED")
        if status not in {"CANCELLED", "REJECTED", "EXPIRED", "FILLED"}:
            return {"status": "PENDING"}
        requested = int(order.get("qty_requested") or order.get("qty") or 0)
        if status == "CANCELLED" and observation.get("filled_qty_present") is False:
            return {"status": "PENDING", "reason": "cancel_fill_qty_missing"}
        filled_raw = observation.get("filled_qty")
        if filled_raw in (None, ""):
            filled_raw = observation.get("cumulative_filled_qty")
        if status == "CANCELLED" and filled_raw in (None, ""):
            return {"status": "PENDING", "reason": "cancel_fill_qty_missing"}
        filled = int(float(filled_raw)) if filled_raw not in (None, "") else 0
        # Two distinct quantities must not be conflated.  KIS reports
        # remaining_qty as the *live broker order* leaves (zero after cancel);
        # the semantic action can still need all requested shares.
        remaining_raw = observation.get("remaining_qty")
        if requested <= 0 or filled < 0 or filled > requested:
            return {"status": "PENDING", "reason": "terminal_quantity_out_of_range"}
        if status == "CANCELLED":
            # Never infer a successful cancel merely because a field was absent.
            if remaining_raw in (None, ""):
                return {"status": "PENDING", "reason": "cancel_broker_remaining_missing"}
            try:
                broker_open_qty = int(remaining_raw)
            except (TypeError, ValueError):
                return {"status": "PENDING", "reason": "cancel_broker_remaining_invalid"}
            if broker_open_qty != 0:
                return {"status": "PENDING", "reason": "cancel_still_broker_open"}
            # This argument is the semantic remaining quantity, *not* KIS open
            # quantity.  The original KIS observation below preserves zero.
            remaining = requested - filled
        else:
            remaining = (
                max(0, int(remaining_raw))
                if remaining_raw not in (None, "")
                else max(0, requested - filled)
            )
        terminal_evidence_type = str(
            observation.get("evidence_type") or "TQQQ_TTL_BROKER_REQUERY"
        )
        accounting_evidence_type = (
            "KIS_ORDER_CUMULATIVE_ACTUAL"
            if filled > 0
            else terminal_evidence_type
        )
        raw_observation = {
            **observation,
            "terminal_evidence_type": terminal_evidence_type,
        }
        return apply_broker_order_observation(
            trade_date=str(order["trade_date"]),
            client_order_key=str(order["client_order_key"]),
            raw_order_no=str(order["order_no"]),
            canonical_order_no=normalize_us_order_no(str(order["order_no"])),
            symbol=str(order["symbol"]),
            side="BUY",
            requested_qty=requested,
            filled_qty=filled,
            remaining_qty=remaining,
            broker_status=status,
            evidence_type=accounting_evidence_type,
            observed_at=observation.get("observed_at"),
            raw_row=raw_observation,
        )

    def pending_buy_notional(self, trade_date: date, symbol: str = "TQQQ") -> float:
        """Capital reserved by unresolved BUY ACK/pending quantities."""
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            sql = """
                SELECT COALESCE(SUM(
                    CASE WHEN qty_requested > 0 THEN
                        committed_notional_usd * GREATEST(qty_requested-qty_filled,0) / qty_requested
                    ELSE committed_notional_usd END
                ),0)
                FROM us_orders WHERE trade_date=:trade_date AND symbol=:symbol AND side='BUY'
                  AND status IN ('INTENT','SUBMITTED','ACK','OPEN','PENDING','PARTIALLY_FILLED',
                                 'RECONCILE_PENDING','ACK_DB_FAILED')
            """
            params = {"trade_date": trade_date, "symbol": symbol}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            value = conn.execute(text(sql), params).scalar()
        return max(0.0, float(value or 0))

    def next_full_exit_sequence(self, trade_date: date, cycle_id: str) -> int:
        """Return a deterministic retry sequence after terminal full-exit orders."""
        prefix = f"TQQQ_INF_V3:{cycle_id}:{trade_date.isoformat()}:SELL%"
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            sql = """SELECT COUNT(*) FROM us_orders
                WHERE symbol='TQQQ' AND side='SELL' AND client_order_key LIKE :prefix
                  AND status IN ('CANCELLED','REJECTED','EXPIRED')"""
            params = {"prefix": prefix}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            value = conn.execute(text(sql), params).scalar()
        return int(value or 0) + 1

    def has_pending_infinite_order(self, symbol: str = "TQQQ") -> bool:
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            sql = """SELECT 1 FROM us_orders
                WHERE symbol=:symbol
                  AND status IN ('INTENT','SUBMITTED','ACK','PENDING','PARTIALLY_FILLED','RECONCILE_PENDING','ACK_DB_FAILED')
                  AND client_order_key LIKE 'TQQQ_INF_V3:%'"""
            params = {"symbol": symbol}
            if epoch_id:
                sql += " AND trading_epoch_id=:epoch_id"
                params["epoch_id"] = epoch_id
            sql += " LIMIT 1"
            return bool(conn.execute(text(sql), params).first())

    def find_recovery_cycle_id(self, symbol: str = "TQQQ") -> str | None:
        """Reuse the newest durable Infinite key without rewriting its identity."""
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            if epoch_id:
                row = conn.execute(text("""
                    SELECT client_order_key FROM (
                        SELECT client_order_key, created_at FROM us_orders
                        WHERE symbol=:symbol AND trading_epoch_id=:epoch_id
                        UNION ALL
                        SELECT client_order_key, created_at FROM us_order_intents
                        WHERE symbol=:symbol AND trading_epoch_id=:epoch_id
                    ) history
                    WHERE client_order_key LIKE 'TQQQ_INF_V3:%'
                    ORDER BY created_at DESC NULLS LAST LIMIT 1
                """), {"symbol": symbol, "epoch_id": epoch_id}).first()
            else:
                row = conn.execute(text("""
                    SELECT client_order_key FROM (
                        SELECT client_order_key, created_at FROM us_orders WHERE symbol=:symbol
                        UNION ALL
                        SELECT client_order_key, created_at FROM us_order_intents WHERE symbol=:symbol
                    ) history
                    WHERE client_order_key LIKE 'TQQQ_INF_V3:%'
                    ORDER BY created_at DESC NULLS LAST LIMIT 1
                """), {"symbol": symbol}).first()
        key = str(row[0] if row else "")
        parts = key.split(":")
        return parts[1] if len(parts) >= 3 and parts[1] else None

    def backfill_tqqq_attribution(self, strategy_version: str) -> None:
        """Add ownership JSON only; quantities, prices, fills and keys are untouched."""
        attribution = json.dumps({
            "strategy_owner": "TQQQ_INFINITE", "strategy_name": "TQQQ_INFINITE",
            "strategy_version": strategy_version, "sleeve_id": "TQQQ_INFINITE",
            "ownership_source": "SYMBOL_INVARIANT_RECOVERY",
        })
        with self.engine.begin() as conn:
            for table in ("us_order_intents", "us_orders", "us_fills"):
                conn.execute(text(f"""
                    UPDATE {table} SET meta=COALESCE(meta, '{{}}'::jsonb) || CAST(:attribution AS jsonb)
                    WHERE symbol='TQQQ' AND (
                        COALESCE(meta->>'strategy_owner','') <> 'TQQQ_INFINITE'
                        OR COALESCE(meta->>'sleeve_id','') <> 'TQQQ_INFINITE'
                    )
                """), {"attribution": attribution})

    def load_verified_cycle_entry_evidence(self, *, cycle_id: str) -> dict | None:
        """Read ONLY an original, KIS-actual BUY 5W1H for this TQQQ cycle.

        A filled BUY alone cannot manufacture missing decision evidence.
        No account/epoch/owner/cycle fallback or latest-symbol substitution.
        This is audit-only and never grants a broker SELL authorization.
        """
        from trader.us.decision_evidence_5w1h import verify_decision_evidence
        from trader.us.utils.order_no import normalize_us_order_no
        from trader.us.db.repos import _us_execution_claim_scope

        cycle = str(cycle_id or "").strip()
        if not cycle:
            return None
        try:
            with self.engine.connect() as conn:
                epoch = self._epoch_id(conn, required=True)
                scope = _us_execution_claim_scope()
                if (not epoch
                        or str(scope.get("env") or "").lower() != "practice"
                        or str(scope.get("market") or "").upper() != "US"
                        or str(scope.get("trading_epoch_id") or "") != str(epoch)
                        or not scope.get("account_id")):
                    return None
                # Existing actual fill/intent rows may have NULL account_id.
                # The authoritative hashed account scope is in the Claim.
                # LEFT joins are intentional: if the FIRST real KIS fill has
                # no intent/claim, we must see and reject that row, NOT skip
                # it and falsely promote a later ADD to an original BUY.
                # This is read-only; never synthesize missing identities.
                rows = conn.execute(text("""
                    SELECT f.trade_date,f.qty,f.side,f.order_no,
                           f.client_order_key,f.meta AS fill_meta,
                           f.account_id AS fill_account_id,
                           i.account_id AS intent_account_id,
                           i.strategy AS intent_strategy,
                           i.meta AS intent_meta,
                           c.account_id AS claim_account_id,
                           c.lifecycle_id AS claim_lifecycle,
                           c.strategy_owner AS claim_owner,
                           c.action_key AS claim_action_key,
                           a.attempt_id AS claim_attempt_id
                      FROM us_fills f
                      LEFT JOIN us_order_intents i
                        ON i.client_order_key=f.client_order_key
                       AND i.trading_epoch_id=f.trading_epoch_id
                       AND i.trade_date<=f.trade_date
                       AND i.symbol=f.symbol AND i.side=f.side
                      LEFT JOIN us_execution_attempts a
                        ON a.client_order_key=f.client_order_key
                      LEFT JOIN us_execution_claims c
                        ON c.action_key=a.action_key
                       AND c.trading_epoch_id=f.trading_epoch_id
                       AND c.trade_date=i.trade_date
                       AND c.env='practice' AND c.market='US'
                       AND c.strategy_owner='TQQQ_INFINITE'
                       AND c.lifecycle_id=:cycle
                       AND c.account_id=:account
                     WHERE f.symbol='TQQQ' AND f.side='BUY'
                       AND f.trading_epoch_id=:epoch
                       AND f.client_order_key LIKE :prefix
                     ORDER BY f.trade_date ASC,f.filled_at ASC,f.created_at ASC
                     LIMIT 512
                """), {"epoch": str(epoch), "cycle": cycle,
                       "account": str(scope["account_id"]),
                       "prefix": "TQQQ_INF_V3:" + cycle + ":%"}).mappings().all()
            first = None
            first_key = ""
            for row in rows:
                key = str(row.get("client_order_key") or "")
                if not key.startswith("TQQQ_INF_V3:" + cycle + ":"):
                    continue
                fill_meta = self._json_object(row.get("fill_meta"))
                if (str(fill_meta.get("fill_evidence_type") or "")
                        != "KIS_ORDER_CUMULATIVE_ACTUAL"
                        or fill_meta.get("is_synthetic") is True
                        or fill_meta.get("accounting_active") is False):
                    continue
                # The earliest actual BUY in this cycle MUST have a verified
                # original decision. Never skip an unproven first BUY and
                # call a later ADD a verified original entry.
                meta = self._json_object(row.get("intent_meta"))
                expected_account = str(scope["account_id"])
                # NULL optional columns are allowed only when the actual
                # durable claim certifies exact account/epoch/owner/cycle.
                # Non-NULL conflicting denormalized account data is fatal.
                if (str(row.get("intent_strategy") or "") != "TQQQ_INFINITE_V3"
                        or str(meta.get("strategy_owner") or "") != "TQQQ_INFINITE"
                        or str(meta.get("cycle_id") or "") != cycle
                        or str(meta.get("position_lifecycle_id") or "") != cycle
                        or str(meta.get("book") or "") != "TQQQ_INFINITE"
                        or str(row.get("claim_owner") or "") != "TQQQ_INFINITE"
                        or str(row.get("claim_lifecycle") or "") != cycle
                        or str(row.get("claim_account_id") or "") != expected_account
                        or not str(row.get("claim_attempt_id") or "")
                        or not normalize_us_order_no(row.get("order_no"))
                        or (row.get("intent_account_id") not in (None, "")
                            and str(row["intent_account_id"]) != expected_account)
                        or (row.get("fill_account_id") not in (None, "")
                            and str(row["fill_account_id"]) != expected_account)):
                    return None
                try:
                    shares = int(row["qty"])
                    if shares <= 0 or float(row["qty"]) != shares:
                        return None
                except (ValueError, TypeError, OverflowError):
                    return None
                evidence = meta.get("entry_decision_evidence_5w1h")
                if not verify_decision_evidence(evidence):
                    return None if first is None else first
                what = evidence.get("what") or {}
                who = evidence.get("who") or {}
                if (what.get("side") != "BUY" or what.get("symbol") != "TQQQ"
                        or what.get("position_lifecycle_id") != cycle
                        or what.get("decision_id") != "TQQQ_INFINITE:BUY:" + key
                        or who.get("strategy_owner") != "TQQQ_INFINITE"
                        or meta.get("entry_decision_evidence_sha256") != evidence["sha256"]):
                    return None if first is None else first
                if first is None:
                    first, first_key = evidence, key
                elif first_key == key and first["sha256"] != evidence["sha256"]:
                    return None  # conflicting proof for the original actual BUY
            return first
        except Exception as exc:
            logger.warning(
                "[TQQQ_INF][5W1H][ORIGINAL_LOOKUP_UNVERIFIED] error_type=%s",
                type(exc).__name__,
            )
            return None


    @staticmethod
    def _scope_cycle_fill_query(sql: str, params: dict, state: InfiniteState,
                                epoch_id: str | None) -> tuple[str, dict]:
        # Filter the same exact prefix already required by _belongs_to_cycle
        # before transferring joined fill/intent/order JSON. This is a fresh
        # query every time, NOT a cross-tick cache or attribution shortcut.
        if (os.getenv("KIS_ENV", "").strip().lower() == "practice"
                and os.getenv("US_TQQQ_EXACT_CYCLE_FILL_QUERY", "1") == "1"
                and epoch_id and state.symbol == "TQQQ"
                and state.strategy_id == "TQQQ_INFINITE_V3" and state.cycle_id):
            prefix = f"TQQQ_INF_V3:{state.cycle_id}:"
            # substring equality, not LIKE: underscores/percent characters
            # in a cycle key are literal and cannot admit a different cycle.
            sql += " AND substr(f.client_order_key,1,:cycle_prefix_len)=:cycle_prefix"
            params = {**params, "cycle_prefix_len": len(prefix), "cycle_prefix": prefix}
        return sql, params

    def fill_accounting(self, state: InfiniteState, trading_date: date) -> tuple[float, float, float, date | None, float | None]:
        """Return cycle BUY total, today's BUY total, cycle SELL total, last BUY date and first fill price."""
        start = state.cycle_start_date or trading_date
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            params = {"symbol": state.symbol, "start": start}
            if epoch_id:
                sql = """
                    SELECT f.trade_date,f.side,f.qty,f.price_usd,f.meta,
                           f.client_order_key,f.order_no,
                           i.strategy AS intent_strategy,i.meta AS intent_meta,
                           o.meta AS order_meta
                    FROM us_fills f
                    LEFT JOIN us_order_intents i
                      ON i.client_order_key=f.client_order_key
                     AND i.trading_epoch_id=f.trading_epoch_id
                    LEFT JOIN us_orders o
                      ON o.client_order_key=f.client_order_key
                     AND o.trading_epoch_id=f.trading_epoch_id
                    WHERE f.symbol=:symbol AND f.trade_date>=:start
                      AND f.trading_epoch_id=:epoch_id
                """
                params["epoch_id"] = epoch_id
            else:
                sql = """
                    SELECT f.trade_date,f.side,f.qty,f.price_usd,f.meta,
                           f.client_order_key,f.order_no,
                           i.strategy AS intent_strategy,i.meta AS intent_meta,
                           o.meta AS order_meta
                    FROM us_fills f
                    LEFT JOIN us_order_intents i ON i.client_order_key=f.client_order_key
                    LEFT JOIN us_orders o ON o.client_order_key=f.client_order_key
                    WHERE f.symbol=:symbol AND f.trade_date>=:start
                """
            sql, params = self._scope_cycle_fill_query(sql, params, state, epoch_id)
            sql += " ORDER BY f.trade_date,f.filled_at,f.created_at"
            rows = conn.execute(text(sql), params).mappings().all()
        return self._summarize_fill_rows(rows, state, trading_date)

    def cycle_fill_stats(self, state: InfiniteState, trading_date: date) -> dict[str, Any]:
        """Extended fill diagnostics without changing ``fill_accounting``'s tuple contract."""
        start = state.cycle_start_date or trading_date
        with self.engine.connect() as conn:
            epoch_id = self._epoch_id(conn)
            params = {"symbol": state.symbol, "start": start}
            if epoch_id:
                sql = """
                    SELECT f.trade_date,f.side,f.qty,f.price_usd,f.meta,f.client_order_key,
                           i.strategy AS intent_strategy,i.meta AS intent_meta,o.meta AS order_meta
                    FROM us_fills f
                    LEFT JOIN us_order_intents i ON i.client_order_key=f.client_order_key
                     AND i.trading_epoch_id=f.trading_epoch_id
                    LEFT JOIN us_orders o ON o.client_order_key=f.client_order_key
                     AND o.trading_epoch_id=f.trading_epoch_id
                    WHERE f.symbol=:symbol AND f.trade_date>=:start
                      AND f.trading_epoch_id=:epoch_id
                """
                params["epoch_id"] = epoch_id
            else:
                sql = """
                    SELECT f.trade_date,f.side,f.qty,f.price_usd,f.meta,f.client_order_key,
                           i.strategy AS intent_strategy,i.meta AS intent_meta,o.meta AS order_meta
                    FROM us_fills f
                    LEFT JOIN us_order_intents i ON i.client_order_key=f.client_order_key
                    LEFT JOIN us_orders o ON o.client_order_key=f.client_order_key
                    WHERE f.symbol=:symbol AND f.trade_date>=:start
                """
            sql, params = self._scope_cycle_fill_query(sql, params, state, epoch_id)
            sql += " ORDER BY f.trade_date,f.filled_at,f.created_at"
            rows = conn.execute(text(sql), params).mappings().all()
        summary = self._summarize_fill_rows(rows, state, trading_date)
        last_price = None
        last_profit_stage = None
        for row in rows:
            if self._belongs_to_cycle(row, state) and str(row.get("side") or "").upper() == "BUY":
                meta = self._json_object(row.get("meta"))
                if meta.get("accounting_active") is not False:
                    value = float(row.get("price_usd") or 0)
                    if value > 0:
                        last_price = value
            if self._belongs_to_cycle(row, state) and str(row.get("side") or "").upper() == "SELL":
                metas = (self._json_object(row.get("meta")), self._json_object(row.get("intent_meta")),
                         self._json_object(row.get("order_meta")))
                stage = next((str(meta.get("desired_profit_stage") or meta.get("profit_stage") or "").upper()
                              for meta in metas if meta.get("desired_profit_stage") or meta.get("profit_stage")), "")
                if stage:
                    last_profit_stage = stage.removesuffix("_SUBMITTED").removesuffix("_FILLED") + "_FILLED"
        # READY is a pre-HTTP reservation, not an open position.  Only
        # same-cycle KIS *actual* cumulative fills may activate it.  Broker
        # average-price fallback, ACK and synthetic/retired accounting rows
        # must never be interpreted as a matching fill.
        actual_buy_shares = actual_sell_shares = 0
        for row in rows:
            if not self._belongs_to_cycle(row, state):
                continue
            meta = self._json_object(row.get("meta"))
            if (
                meta.get("fill_evidence_type") != "KIS_ORDER_CUMULATIVE_ACTUAL"
                or meta.get("is_synthetic") is True
                or meta.get("accounting_active") is False
            ):
                continue
            raw = row.get("qty")
            if isinstance(raw, bool):
                continue
            try:
                shares = int(raw)
                if shares <= 0 or float(raw) != shares:
                    continue
            except (ValueError, TypeError, OverflowError):
                continue
            side = str(row.get("side") or "").upper()
            if side == "BUY":
                actual_buy_shares += shares
            elif side == "SELL":
                actual_sell_shares += shares
        return {"confirmed_buy_shares": actual_buy_shares,
                "confirmed_net_shares": actual_buy_shares - actual_sell_shares,
                "total_buy_notional": summary[0], "daily_buy_notional": summary[1],
                "total_sell_notional": summary[2], "last_buy_date": summary[3],
                "first_fill_price": summary[4], "last_buy_fill_price": last_price,
                "last_rebound_probe_fill_date": self._last_rebound_probe_fill_date(rows, state),
                "last_profit_stage": last_profit_stage}

    @classmethod
    def _last_rebound_probe_fill_date(cls, rows: list[Any], state: InfiniteState) -> date | None:
        """Return only an attributed, actual BUY fill tagged as a rebound probe."""
        last_date = None
        for row in rows:
            if not cls._belongs_to_cycle(row, state) or str(row.get("side") or "").upper() != "BUY":
                continue
            fill_meta = cls._json_object(row.get("meta"))
            intent_meta = cls._json_object(row.get("intent_meta"))
            order_meta = cls._json_object(row.get("order_meta"))
            if fill_meta.get("accounting_active") is False:
                continue
            if any(str(meta.get("policy_action") or "").upper() == "REBOUND_PROBE"
                   for meta in (fill_meta, intent_meta, order_meta)):
                last_date = row.get("trade_date")
        return last_date

    @classmethod
    def _summarize_fill_rows(cls, rows: list[Any], state: InfiniteState,
                             trading_date: date) -> tuple[float, float, float, date | None, float | None]:
        buys = daily = sells = 0.0
        last_buy = None
        anchor = None
        for row in rows:
            if not cls._belongs_to_cycle(row, state):
                continue
            meta = row.get("meta") or {}
            if isinstance(meta, str):
                try: meta = json.loads(meta)
                except ValueError: meta = {}
            if meta.get("accounting_active") is False:
                continue
            notional = float(row.get("qty") or 0) * float(row.get("price_usd") or 0)
            side = str(row.get("side") or "").upper()
            if side == "BUY":
                buys += notional
                last_buy = row["trade_date"]
                anchor = anchor or float(row.get("price_usd") or 0) or None
                if row["trade_date"] == trading_date:
                    daily += notional
            elif side == "SELL":
                sells += notional
        return buys, daily, sells, last_buy, anchor

    @staticmethod
    def _json_object(value: Any) -> dict:
        if isinstance(value, dict):
            return value
        if isinstance(value, str):
            try:
                parsed = json.loads(value)
                return parsed if isinstance(parsed, dict) else {}
            except ValueError:
                return {}
        return {}

    @classmethod
    def _belongs_to_cycle(cls, row: Any, state: InfiniteState) -> bool:
        """Strict attribution: identity plus persisted strategy/book/cycle evidence."""
        if not state.cycle_id:
            return False
        key = str(row.get("client_order_key") or "")
        expected_prefix = f"TQQQ_INF_V3:{state.cycle_id}:"
        if not key.startswith(expected_prefix):
            return False
        fill_meta = cls._json_object(row.get("meta"))
        intent_meta = cls._json_object(row.get("intent_meta"))
        order_meta = cls._json_object(row.get("order_meta"))
        metadata = (fill_meta, intent_meta, order_meta)
        strategy_ok = str(row.get("intent_strategy") or "") == "TQQQ_INFINITE_V3" or any(
            str(meta.get("strategy") or "") == "TQQQ_INFINITE_V3" for meta in metadata
        )
        book_ok = any(str(meta.get("book") or "") == "TQQQ_INFINITE" for meta in metadata)
        cycle_ok = any(str(meta.get("cycle_id") or "") == state.cycle_id for meta in metadata)
        return strategy_ok and book_ok and cycle_ok

    def reconcile_metadata(self, state: InfiniteState, *, trading_date: date, broker_qty: int,
                           broker_average_price: float, core_cap: float,
                           rebound_cooldown: int = 3) -> InfiniteState:
        stats = self.cycle_fill_stats(state, trading_date)
        buys, last_buy, first_price = stats["total_buy_notional"], stats["last_buy_date"], stats["first_fill_price"]
        if broker_qty > 0 and buys <= 0:
            # Missing historical attribution must not erase a real KIS holding.
            # The broker balance is the recovery notional authority; no qty,
            # average price, fill or client key is synthesized or rewritten.
            buys = broker_qty * broker_average_price
        core = min(buys, core_cap)
        reserve = max(0.0, buys - core)
        anchor = state.anchor_price or first_price or (broker_average_price if broker_qty > 0 else None)
        age = state.cycle_age_trading_days
        if state.cycle_start_date:
            from datetime import timedelta
            from trader.us.market_calendar import is_us_trading_day
            cursor = state.cycle_start_date
            age = 0
            while cursor < trading_date:
                cursor += timedelta(days=1)
                age += int(is_us_trading_day(cursor))
        if state.status == Status.EXIT_PENDING and broker_qty == 0:
            return replace(state, status=Status.COMPLETE, cycle_complete_date=trading_date,
                           last_exit_date=trading_date, anchor_price=None, core_filled_notional=0,
                           reserve_filled_notional=0, reserve_unlocked=False, market_crash_streak=0,
                           cycle_age_trading_days=age)
        actual_last_buy_price = (stats["last_buy_fill_price"]
                                 or state.metadata.get("last_buy_fill_price"))
        metadata = {**state.metadata, "last_buy_fill_price": actual_last_buy_price,
                    "broker_qty": broker_qty, "broker_average_price": broker_average_price}
        pending_stage = str(state.metadata.get("pending_profit_stage") or "").upper()
        filled_stage = str(stats.get("last_profit_stage") or "").upper()
        terminal_pending_profit = (
            pending_stage.endswith("_SUBMITTED")
            and filled_stage.endswith("_FILLED")
            and pending_stage.removesuffix("_SUBMITTED") == filled_stage.removesuffix("_FILLED")
        )
        if terminal_pending_profit:
            metadata.update(profit_stage=stats["last_profit_stage"], pending_profit_stage=None)
        if actual_last_buy_price:
            metadata.update(buy_reference_price=actual_last_buy_price,
                            buy_reference_source="ATTRIBUTED_BUY_FILL",
                            recovery_accounting_uncertain=False)
        elif broker_qty > 0 and broker_average_price > 0:
            # This is explicitly a conservative decision reference, not a
            # fabricated fill.  Keep last_buy_fill_price empty so accounting
            # and rebound confirmation cannot mistake the fallback for a fill.
            metadata.update(buy_reference_price=broker_average_price,
                            buy_reference_source="KIS_BROKER_AVG_FALLBACK")
        probe_fill_date = stats.get("last_rebound_probe_fill_date")
        if probe_fill_date:
            from datetime import timedelta
            from trader.us.market_calendar import is_us_trading_day
            cooldown_until = probe_fill_date
            remaining = rebound_cooldown
            while remaining:
                cooldown_until += timedelta(days=1)
                remaining -= int(is_us_trading_day(cooldown_until))
            metadata.update(rebound_probe_date=probe_fill_date.isoformat(),
                            rebound_cooldown_until=cooldown_until.isoformat())
        proven_ready_fill = (
            state.status == Status.READY and bool(state.cycle_id)
            and broker_qty > 0
            and int(stats.get("confirmed_buy_shares") or 0) > 0
            and int(stats.get("confirmed_net_shares") or -1) == broker_qty
        )
        if proven_ready_fill:
            metadata["ready_activation_proof"] = "CURRENT_CYCLE_KIS_ACTUAL_FILL_AND_BROKER_BALANCE"
        status = (
            Status.ACTIVE if proven_ready_fill or (
                state.status == Status.EXIT_PENDING and broker_qty > 0
                and terminal_pending_profit
            ) else state.status
        )
        return replace(state, core_filled_notional=core, reserve_filled_notional=reserve,
                       last_buy_date=last_buy or state.last_buy_date, anchor_price=anchor,
                       cycle_age_trading_days=age, status=status, metadata=metadata)
