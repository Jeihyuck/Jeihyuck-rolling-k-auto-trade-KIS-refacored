"""Exact non-TP native terminal economic receipt and secondary proof.

No new order/claim authority, no mutation of position lifecycle. This is a
separate proof class from the existing TP witness; only the canonical atomic
native order/fill/claim/outbox settlement may create a candidate.
"""
from __future__ import annotations
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
import logging
import os

from sqlalchemy import text
from trader.execution_state import SemanticActionIdentity
from trader.us.utils.order_no import normalize_us_order_no
from trader.us.execution.completed_claim_replay import attempt_eligible, _prior_no_send

logger = logging.getLogger(__name__)

_TYPES = {
    "SOFT_STOP_LOSS": "SOFT_STOP",
    "PERSISTENT_SOFT_STOP_FULL_EXIT": "HARD_STOP",
    "HARD_STOP_LOSS": "HARD_STOP",
    "HARD_STOP_FULL_EXIT": "HARD_STOP",
    "SWING_GIVEBACK_PARTIAL_V3": "PROFIT_DEFENSE_PARTIAL",
}


@dataclass(frozen=True)
class NonTpTerminalScope:
    account_id: str
    trading_epoch_id: str
    portfolio_epoch_id: str
    position_cycle_id: str
    client_order_key: str
    attempt_id: str
    trade_date: str
    symbol: str
    broker_order_no: str
    quantity: int
    kind: str
    stage: str = ""  # no profit capture stage; only SQL projection compatibility


def enabled():
    return os.getenv("US_STAGE4_NON_TP_TERMINAL_WITNESS", "0") == "1"


def classify_order(order, meta):
    """Known native strategy terminal sell class, never a generic reason."""
    if not isinstance(order, dict) or not isinstance(meta, dict):
        return ""
    if (str(meta.get("strategy_owner") or "") != "US_STANDARD"
            or order.get("profit_capture_stage") not in (None, "")
            or meta.get("profit_capture_stage") not in (None, "")
            or order.get("trend_stage") or meta.get("trend_stage")
            or meta.get("forward_management_not_original_buy") is True
            or meta.get("us_legacy_forward_management_version")):
        return ""
    types = {str(v).strip().upper() for v in
             (order.get("exit_type"), meta.get("exit_type")) if v not in (None, "")}
    if len(types) != 1:
        return ""
    kind = _TYPES.get(next(iter(types)), "")
    if not kind:
        return ""
    families = {str(v).strip().upper() for v in
                (order.get("exit_family"), meta.get("exit_family")) if v not in (None, "")}
    if families and families != {kind}:
        return ""
    from trader.us.execution.stage4_terminal_fill_witness import _not_secondary_stage
    if kind != "SOFT_STOP" and not _not_secondary_stage(order, meta):
        return ""
    return kind


def source_compatible(scope, record):
    """KIS source may omit strategy; conflicting explicit metadata is not proof."""
    if not isinstance(scope, NonTpTerminalScope) or not isinstance(record, dict):
        return False
    meta = record.get("meta")
    if not isinstance(meta, dict):
        return False
    if (record.get("trend_stage") or meta.get("trend_stage")
            or record.get("profit_capture_stage") not in (None, "")
            or meta.get("profit_capture_stage") not in (None, "")):
        return False
    types = {str(v).strip().upper() for v in
             (record.get("exit_type"), meta.get("exit_type")) if v not in (None, "")}
    if types and (len(types) != 1 or _TYPES.get(next(iter(types))) != scope.kind):
        return False
    if scope.kind != "SOFT_STOP":
        from trader.us.execution.stage4_terminal_fill_witness import _not_secondary_stage
        if not _not_secondary_stage(record, meta):
            return False
    return True


def _expected_action(order, meta):
    # Mirrors the native router precedence for an existing non-TP SELL. An
    # absent or contradictory original action label is not witness-worthy.
    explicit = [v for v in (meta.get("semantic_action"), order.get("semantic_action"))
                if v not in (None, "")]
    if explicit:
        return str(explicit[0]) if len({str(v) for v in explicit}) == 1 else ""
    family = str(order.get("exit_family") or meta.get("exit_family") or "").strip().upper()
    if family in {"GIVEBACK", "TRAILING_STOP"}:
        return family
    return str(order.get("stage") or order.get("reason") or meta.get("reason") or "")


def _claim_matches(c, scope, action, expected_action):
    if not isinstance(c, dict) or not expected_action:
        return False
    try:
        identity = SemanticActionIdentity(
            env=str(c["env"]), account_id=str(c["account_id"]), market=str(c["market"]),
            trading_epoch_id=str(c["trading_epoch_id"]), strategy_owner=str(c["strategy_owner"]),
            lifecycle_id=str(c["lifecycle_id"]), action=str(c["action"]),
            trade_date=date.fromisoformat(str(c["trade_date"])),
            action_instance=c.get("action_instance"),
        )
    except (KeyError, TypeError, ValueError, OverflowError):
        return False
    return bool(
        c.get("action_key") == identity.action_key == action
        and str(c.get("action") or "").strip().upper() == expected_action.strip().upper()
        and c.get("env") == "practice" and c.get("market") == "US"
        and c.get("strategy_owner") == "US_STANDARD"
        and c.get("account_id") == scope.account_id
        and c.get("trading_epoch_id") == scope.trading_epoch_id
        and c.get("portfolio_epoch_id") == scope.portfolio_epoch_id
        and c.get("position_cycle_id") == c.get("lifecycle_id") == scope.position_cycle_id
        and c.get("trade_date") == scope.trade_date
        and c.get("action_state") == "SATISFIED" and c.get("active_attempt_id") is None
        and c.get("claim_conflicts") == c.get("filled_qty_before_attempt") == 0
        and c.get("target_qty") == c.get("cumulative_filled_qty") == scope.quantity
        and c.get("remaining_target_qty") == 0
    )


def valid_economic_snapshot(row, scope, action, price):
    """Validate complete canonical atomic economics, not soft-stop stage state.

    Secondary lifecycle projection is deliberately separate. The existing
    marker remains required on all unproved open/changed lifecycle inputs.
    """
    from trader.us.execution.stage4_terminal_fill_witness import _scope_matches, _qty, _price
    from trader.us.entry_exit_contract import verify_us_entry_exit_contract
    if (not isinstance(scope, NonTpTerminalScope) or scope.stage != ""
            or scope.kind not in set(_TYPES.values()) or scope.quantity <= 0
            or not all((scope.account_id, scope.trading_epoch_id, scope.portfolio_epoch_id,
                        scope.position_cycle_id, scope.client_order_key, scope.attempt_id,
                        scope.trade_date, scope.symbol, scope.broker_order_no))
            or not row or row["prior_order"] or row["prior_fill"]):
        return False
    # Signed contract verification uses the original canonical JSON number
    # representation; monetary receipt fields use Decimal below.
    if len(row["orders"]) != 1:
        return False
    raw_order = json.loads(row["orders"][0])
    raw_meta = raw_order.get("meta") or {}
    row = {**row, **{key: [json.loads(value, parse_float=Decimal) for value in row[key]]
                     for key in ("orders", "fills", "claims", "attempts", "events", "stages")}}
    # No hidden alternate broker/order alias may survive a selective economic no-op.
    if len(row["orders"]) != 1 or row["stages"]:
        return False
    order = row["orders"][0]
    meta = order.get("meta")
    if (not _scope_matches(order, scope) or order.get("env") != "practice"
            or order.get("dry_run") is not False or order.get("symbol") != scope.symbol
            or order.get("side") != "SELL" or order.get("status") != "FILLED"
            or order.get("client_order_key") != scope.client_order_key
            or order.get("order_no") != scope.broker_order_no
            or order.get("trade_date") != scope.trade_date
            or order.get("qty_requested") != scope.quantity
            or order.get("qty_filled") != scope.quantity
            or _price(order.get("avg_price_usd")) != price
            or classify_order(order, meta) != scope.kind):
        return False
    contract = raw_meta.get("entry_exit_contract")
    if (not isinstance(contract, dict) or not verify_us_entry_exit_contract(contract)
            or contract.get("sha256") != meta.get("entry_exit_contract_sha256")
            or contract.get("version") != meta.get("entry_exit_contract_version")
            or meta.get("execution_action_key") != action
            or meta.get("submit_attempt_id") != scope.attempt_id
            or meta.get("position_lifecycle_id") != scope.position_cycle_id
            or meta.get("source_endpoint") != "KIS_INQUIRE_CCNL"
            or meta.get("is_synthetic") is not False):
        return False
    active = [r for r in row["fills"] if (r.get("meta") or {}).get("accounting_active") is not False]
    if len(active) != 1:
        return False
    f = active[0]
    fm = f.get("meta") or {}
    if (not _scope_matches(f, scope) or f.get("trade_date") != scope.trade_date
            or f.get("symbol") != scope.symbol or f.get("side") != "SELL"
            or f.get("client_order_key") != scope.client_order_key
            or f.get("order_no") != scope.broker_order_no
            or f.get("qty") != scope.quantity or _price(f.get("price_usd")) != price
            or fm.get("fill_evidence_type") != "KIS_ORDER_CUMULATIVE_ACTUAL"
            or fm.get("is_synthetic") is not False
            or fm.get("source_endpoint") != "KIS_INQUIRE_CCNL"
            or _qty(fm.get("cumulative_filled_qty")) != scope.quantity
            or _qty(fm.get("requested_qty")) != scope.quantity
            or _qty(fm.get("remaining_qty")) != 0):
        return False
    claims, attempts = row["claims"], row["attempts"]
    if (len(claims) != 1 or not attempts
            or not _claim_matches(claims[0], scope, action, _expected_action(order, meta))
            or not attempt_eligible(attempts[-1], scope)
            or not all(a.get("action_key") == action for a in attempts)
            or [a["attempt_no"] for a in attempts] != list(range(1, len(attempts)+1))
            or not all(type(a.get("requested_qty")) is int and a["requested_qty"] > 0 for a in attempts)):
        return False
    prior_keys = {a["client_order_key"] for a in attempts[:-1]}
    if not _prior_no_send(attempts[:-1], [e for e in row["events"] if e.get("client_order_key") in prior_keys], scope):
        return False
    outbox = [e for e in row["events"] if e.get("client_order_key") == scope.client_order_key
              and e.get("event_type") == "ORDER_FILLED"
              and (e.get("payload") or {}).get("settlement_atomic") is True]
    if len(outbox) != 1:
        return False
    e = outbox[0]
    return bool(_scope_matches(e, scope)
        and e.get("trade_date") == scope.trade_date and e.get("symbol") == scope.symbol
        and e.get("side") == "SELL" and e.get("submit_attempt_id") == scope.attempt_id
        and e.get("position_lifecycle_id") == scope.position_cycle_id
        and e.get("raw_broker_order_no") == scope.broker_order_no
        and normalize_us_order_no(e.get("canonical_broker_order_no")) == normalize_us_order_no(scope.broker_order_no)
        and e.get("requested_qty") == e.get("cumulative_filled_qty") == scope.quantity
        and e.get("profit_capture_stage") in (None, "")
        and e["payload"].get("economic_state_committed_visibility") == "POSTGRES_TRANSACTION_COMMIT")


def closed_secondary_indices(proved, *, trade_date, scope):
    """Fresh exact closed-lifecycle proof only, no memory/no state writes.

    An open, missing, ambiguous, other-account or new lifecycle always keeps
    the original guarded secondary projection; do not treat absence as close.
    """
    soft = {i: w.scope for i, w in proved.items()
            if isinstance(w.scope, NonTpTerminalScope) and w.scope.kind == "SOFT_STOP"}
    if not soft:
        return set()
    try:
        from trader.account_state import get_account_key, resolve_env_name
        from trader.us.db.repos import _get_engine_or_none
        if resolve_env_name() != "practice" or scope.get("env") != "practice" or scope.get("market") != "US":
            return set()
        raw_account = get_account_key(env="practice")
        account = hashlib.sha256(raw_account.encode()).hexdigest()
        epoch = scope.get("trading_epoch_id")
        if (not epoch or account != scope.get("account_id")
                or any(w.account_id != account or w.trading_epoch_id != epoch
                       or w.trade_date != trade_date for w in soft.values())):
            return set()
        engine = _get_engine_or_none()
        if engine is None or getattr(engine.dialect, "name", "") != "postgresql":
            return set()
        with engine.begin() as conn:
            rows = conn.execute(text("""
                WITH active AS MATERIALIZED (
                  SELECT trading_epoch_id FROM trading_epochs
                   WHERE env='practice' AND account_id=:raw_account AND status='ACTIVE'
                )
                SELECT symbol, state FROM us_position_risk_state
                 WHERE trading_epoch_id=:epoch AND trade_date=CAST(:td AS date)
                   AND symbol=ANY(:symbols)
                   AND (SELECT COUNT(*) FROM active)=1
                   AND :epoch=(SELECT MIN(trading_epoch_id) FROM active)
            """), {"raw_account": raw_account, "epoch": epoch, "td": trade_date,
                     "symbols": sorted({w.symbol for w in soft.values()})}).mappings().all()
        by_symbol = {r["symbol"]: r["state"] for r in rows}
        if len(by_symbol) != len(rows):
            return set()
        accepted = set()
        for i, w in soft.items():
            state = by_symbol.get(w.symbol)
            life = state.get("lifecycle") if isinstance(state, dict) else None
            if not isinstance(life, dict):
                continue
            try:
                closed_at = datetime.fromisoformat(str(life["closed_at"]).replace("Z", "+00:00"))
                if closed_at.utcoffset() is None:
                    continue
            except (KeyError, TypeError, ValueError, OverflowError):
                continue
            if (life.get("is_open") is False and type(life.get("last_seen_qty")) is int
                    and life["last_seen_qty"] == 0 and life.get("closed_trade_date") == trade_date
                    and life.get("account_id") == raw_account and life.get("env") == "practice"
                    and life.get("trading_epoch_id") == epoch
                    and life.get("strategy_owner") == "US_STANDARD"
                    and life.get("lifecycle_id") == life.get("position_cycle_id") == w.position_cycle_id
                    and life.get("portfolio_epoch_id") == w.portfolio_epoch_id):
                accepted.add(i)
        return accepted
    except Exception as exc:
        logger.warning("[US_STAGE4][NON_TP_SECONDARY_PROOF_UNAVAILABLE] type=%s", type(exc).__name__)
        return set()


def secondary_required_indices(proved, *, trade_date, scope):
    """Only generic soft receipts may still own a secondary projection."""
    closed = closed_secondary_indices(proved, trade_date=trade_date, scope=scope)
    return {i for i,w in proved.items()
            if isinstance(w.scope, NonTpTerminalScope) and w.scope.kind == "SOFT_STOP" and i not in closed}
