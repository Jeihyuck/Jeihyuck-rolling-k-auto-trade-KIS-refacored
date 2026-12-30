"""One-observation canonical HWM no-op proof inside the actual risk transaction.

No stored cache or authorization is provided. Only a non-increasing, exact
same-day HWM already durable in the risk row can use the proof. A shared
lock on the exact ACTIVE epoch prevents a reset before that commit. The
existing fresh native order gateway remains the execution authority.
"""
from __future__ import annotations

from copy import deepcopy
from dataclasses import dataclass
import logging
import math
import os
from sqlalchemy import inspect, text

logger = logging.getLogger(__name__)


def enabled() -> bool:
    return (
        os.getenv("WSL_RUN_MARKET", "").upper() == "US"
        and os.getenv("KIS_ENV", "").lower() == "practice"
        and os.getenv("STRATEGY_ENV", "").lower() == "practice"
        and os.getenv("US_ORDER_ARMED", "0").lower() in {"1", "true", "yes", "on"}
        and os.getenv("US_ATOMIC_HWM_NOOP_ENABLED", "1") == "1"
    )


def _qty(raw):
    try:
        x = float(raw)
        return int(x) if math.isfinite(x) and x > 0 and int(x) == x else None
    except (ValueError, TypeError, OverflowError):
        return None


def _position_qty(position):
    return _qty(position.get("qty") if position.get("qty") is not None else position.get("holding_qty"))


def _live_local_account(identity):
    from trader.account_state import get_account_key, resolve_env_name
    try:
        return (
            resolve_env_name() == "practice"
            and identity.get("env") == "practice"
            and get_account_key(env="practice") == identity.get("account_id")
        )
    except Exception:
        return False


def canonical_hwm_identity(position):
    """Pure eligibility/identity; no durability or order authority implied."""
    if not enabled() or not isinstance(position, dict):
        return None
    from trader.us.position_lifecycle_state import _position_identity
    from trader.us.strategy_ownership import is_standard_symbol

    identity = _position_identity(position, env=None)
    if (
        not is_standard_symbol(position.get("symbol"))
        or identity.get("strategy_owner") != "US_STANDARD"
        or not all(identity.get(k) for k in ("account_id", "trading_epoch_id", "portfolio_epoch_id",
                                             "position_cycle_id", "position_lifecycle_id"))
        or identity["position_cycle_id"] != identity["position_lifecycle_id"]
        or _position_qty(position) is None
        or not _live_local_account(identity)
    ):
        return None
    return identity


def lock_current_epoch_for_noop(conn, position):
    """Original separate epoch lookup, retained for the exact baseline path."""
    identity = canonical_hwm_identity(position)
    if identity is None:
        return None
    if not inspect(conn).has_table("trading_epochs"):
        raise RuntimeError("US_ATOMIC_HWM_ACTIVE_EPOCH_TABLE_MISSING")
    # Same ACTIVE scope and unique-row rule as active_trading_epoch_id.
    # The migration's partial unique index on (env, account_id) where ACTIVE
    # and this shared row lock fence a concurrent reset through transaction commit.
    rows = conn.execute(text("""
        SELECT trading_epoch_id FROM trading_epochs
         WHERE env=:env AND account_id=:account AND status='ACTIVE'
         ORDER BY started_at DESC, created_at DESC LIMIT 2 FOR SHARE
    """), {"env":"practice", "account":identity["account_id"]}).all()
    if len(rows) != 1:
        raise RuntimeError("US_ATOMIC_HWM_ACTIVE_EPOCH_UNVERIFIED")
    epoch = str(rows[0][0])
    return epoch, identity if epoch == identity["trading_epoch_id"] else None


@dataclass(frozen=True)
class _CommittedNoop:
    position_object: int
    identity: dict
    qty: int
    trade_date: str
    symbol: str
    lifecycle_id: str
    current_price: float
    entry_price: float
    observation: object
    lifecycle: dict


def build_locked_noop(*, committed, position, identity, symbol, trade_date,
                      current_price, entry_price, now):
    """Called before the risk transaction commits, while epoch/risk locks hold."""
    if identity is None or not isinstance(position, dict) or not _live_local_account(identity):
        return None
    from trader.us.position_lifecycle_state import _same_transaction_hwm_row, _position_identity
    if _position_identity(position, env=None) != identity:
        return None
    lifecycle_id = identity["position_lifecycle_id"]
    # Reuse the pre-existing exact same-day HWM no-op predicate; never
    # manufacture a contract, lifecycle, timestamp or peak.
    if _same_transaction_hwm_row(
        symbol=symbol, trade_date=trade_date, lifecycle_id=lifecycle_id,
        current_price=current_price, entry_price=entry_price, position=position,
        committed_risk_state=committed,
    ) is None:
        return None
    leaf = (committed.get("state") or {}).get("lifecycle") or {}
    qty = _position_qty(position)
    if qty is None or _qty(leaf.get("last_seen_qty")) != qty:
        return None
    return _CommittedNoop(
        id(position), deepcopy(identity), qty, str(trade_date), symbol,
        lifecycle_id, float(current_price), float(entry_price), now, deepcopy(leaf),
    )


def discard_noop(committed):
    if hasattr(committed, "_one_observation_hwm_noop"):
        committed._one_observation_hwm_noop = None


def take_committed_noop(*, committed, position, symbol, trade_date,
                        lifecycle_id, current_price, entry_price, now):
    # Single consumption by the exact snapshot caller; never persisted or
    # copied into an authorization token. A different observation cannot use it.
    proof = getattr(committed, "_one_observation_hwm_noop", None)
    discard_noop(committed)
    if not isinstance(proof, _CommittedNoop) or not isinstance(position, dict):
        return None
    from trader.us.position_lifecycle_state import _position_identity
    if (
        not enabled() or position.get("risk_state") is not committed
        or proof.position_object != id(position)
        or proof.observation != now or proof.symbol != symbol
        or proof.trade_date != str(trade_date) or proof.lifecycle_id != str(lifecycle_id)
        or proof.current_price != float(current_price) or proof.entry_price != float(entry_price)
        or proof.qty != _position_qty(position)
        or _position_identity(position, env=None) != proof.identity
        or not _live_local_account(proof.identity)
    ):
        return None
    if (committed.get("state") or {}).get("lifecycle") != proof.lifecycle:
        return None
    # Preserve the existing observation vocabulary so the speedup is not
    # achieved by suppressing diagnostic evidence or changing daily counters.
    logger.info("[US_POSITION][HIGH_WATERMARK_REUSE_COMMITTED] symbol=%s lifecycle_id=%s", symbol, lifecycle_id)
    logger.info("[US_POSITION][HIGH_WATERMARK_NOOP] symbol=%s lifecycle_id=%s saved=%.4f reason=same_cycle_same_day_non_increasing",
                symbol, lifecycle_id, float(proof.lifecycle["high_watermark"]))
    logger.info("[US_POSITION][HIGH_WATERMARK_NOOP_ATOMIC_COMMIT] symbol=%s lifecycle_id=%s", symbol, lifecycle_id)
    return deepcopy(proof.lifecycle)
