"""Fresh, narrow terminal-receipt replay witness for the Stage4 practice writer.

A witness can only be captured INSIDE the original atomic order/fill/TP/Claim
transaction, after its normal outbox insertion. It is never authority to place
orders. Every replay first fetches KIS again, then reads the entire previously
proved economic/claim/stage scope in a fresh PostgreSQL statement. No cached
DB row or timestamp grants READY. A changed/missing witness falls back to the
same canonical write path. Only exact full native US_STANDARD TP with no
trend/soft-stop stage marker is eligible; legacy/partial/conflicting receipts
stay on the existing path.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass, replace
from decimal import Decimal, InvalidOperation
import hashlib
import json
import logging
from typing import Any

from sqlalchemy import text
from trader.us.execution.completed_claim_replay import (
    USCompletedFillScope, claim_eligible, attempt_eligible, _prior_no_send, _stage_done,
)
from trader.us.utils.order_no import normalize_us_order_no

logger = logging.getLogger(__name__)
_capture: ContextVar[list | None] = ContextVar("stage4_terminal_fill_witness_capture", default=None)


@dataclass(frozen=True)
class TerminalReceiptWitness:
    scope: USCompletedFillScope
    action_key: str
    price: str
    state_digest: str
    receipt_digest: str = ""
    legacy_broker_observation: bool = False


@contextmanager
def capture_terminal_receipts(enabled: bool):
    """The worker only retains captures after the ENTIRE save returns OK."""
    captured = []
    token = _capture.set(captured if enabled else None)
    try:
        yield captured
    finally:
        _capture.reset(token)


def _qty(value):
    if type(value) is bool:
        raise ValueError("US_STAGE4_BOOLEAN_QUANTITY")
    d = Decimal(str(value))
    if not d.is_finite() or d != d.to_integral_value():
        raise ValueError("US_STAGE4_INVALID_QUANTITY")
    return int(d)


def _price(value):
    d = Decimal(str(value))
    if not d.is_finite() or d <= 0:
        raise ValueError("US_STAGE4_INVALID_PRICE")
    return d


def _not_secondary_stage(record, meta):
    """Only a proved TP (not a trend or soft-stop execution) is elidable."""
    if not isinstance(meta, dict):
        return False
    if meta.get("trend_stage") or record.get("trend_stage"):
        return False
    tokens = [record.get(k) for k in ("exit_type", "exit_reason", "reason")]
    tokens += [meta.get(k) for k in ("exit_type", "exit_reason", "stop_type", "reason")]
    return not {"SOFT_STOP", "SOFT_STOP_LOSS"}.intersection(
        str(v or "").strip().upper() for v in tokens
    )


def native_identity(row, trade_date, *, allow_secondary=False):
    """Exact, full cumulative receipt; omitted remaining is not manufactured.

    KIS can omit remaining_qty even when requested==cumulative. This only
    identifies a candidate for matching a *separately proved* terminal DB row;
    no terminal state is inferred from an absent field. A positive or
    contradictory remaining, quantity, source or order identity is not eligible.
    """
    if not isinstance(row, dict):
        return None
    m = row.get("meta")
    if (not isinstance(m, dict) or not isinstance(row.get("raw"), dict)
            or row.get("fill_evidence_type") != "KIS_ORDER_CUMULATIVE_ACTUAL"
            or m.get("fill_evidence_type") != "KIS_ORDER_CUMULATIVE_ACTUAL"
            or m.get("source_endpoint") != "KIS_INQUIRE_CCNL"
            or m.get("is_synthetic") is not False
            or str(row.get("side") or "").upper() != "SELL"
            or str(row.get("status") or "").upper() in
                {"CANCELLED", "CANCELED", "REJECTED", "FAILED", "EXPIRED", "PARTIALLY_FILLED", "OPEN"}
            or (not allow_secondary and not _not_secondary_stage(row, m))):
        return None
    no = str(row.get("order_no") or "")
    sym = str(row.get("symbol") or "").upper()
    if not sym or not no or not normalize_us_order_no(no):
        return None
    if any(v not in (None, "", no) for v in (row.get("order_no_raw"), m.get("order_no_raw"))):
        return None
    if any(v not in (None, "", str(trade_date)) for v in (row.get("trade_date"), m.get("trade_date"))):
        return None
    try:
        qty = _qty(row.get("requested_qty"))
        if not (qty > 0 and qty == _qty(row.get("cumulative_filled_qty"))
                == _qty(row.get("qty")) == _qty(m.get("requested_qty"))
                == _qty(m.get("cumulative_filled_qty"))):
            return None
        for remaining in (row.get("remaining_qty"), m.get("remaining_qty")):
            if remaining is not None and _qty(remaining) != 0:
                return None
        px = _price(row.get("avg_price_usd"))
        for value in (row.get("price"), row.get("price_usd"), m.get("avg_price_usd")):
            if value is not None and _price(value) != px:
                return None
    except (ValueError, TypeError, InvalidOperation):
        return None
    return sym, no, qty, px


# One indexed, coherent DB statement for the complete economic proof of each
# candidate; compare the *entire* scoped rows, not a row count / old timestamp.
# Query includes related previous-attempt keys even across epochs, so a new
# contradictory durable ACK/fill invalidates the exact witness.
_SNAPSHOT = text("""
WITH input AS MATERIALIZED (
  SELECT * FROM jsonb_to_recordset(CAST(:keys AS jsonb)) AS k(
    action_key text, account_id text, trading_epoch_id text,
    portfolio_epoch_id text, position_cycle_id text, client_order_key text,
    attempt_id text, trade_date text, symbol text, stage text,
    broker_order_no text, quantity integer)
), active_epoch AS MATERIALIZED (
  SELECT trading_epoch_id FROM trading_epochs
   WHERE env='practice' AND account_id=:account_key AND status='ACTIVE'
), snapshot AS MATERIALIZED (
SELECT k.client_order_key,
 ARRAY(SELECT row_to_json(o)::text FROM (
     SELECT * FROM us_orders
      WHERE trading_epoch_id=k.trading_epoch_id
        AND trade_date=CAST(k.trade_date AS date)
        AND (order_no=k.broker_order_no OR client_order_key=k.client_order_key
             OR (symbol=k.symbol AND
                 COALESCE(NULLIF(ltrim(btrim(order_no),'0'),''),'0')=
                 COALESCE(NULLIF(ltrim(btrim(k.broker_order_no),'0'),''),'0')))
      ORDER BY id
 ) o) AS orders,
 ARRAY(SELECT row_to_json(f)::text FROM (
     SELECT * FROM us_fills
      WHERE trading_epoch_id=k.trading_epoch_id
        AND trade_date=CAST(k.trade_date AS date)
        AND (order_no=k.broker_order_no OR client_order_key=k.client_order_key)
      ORDER BY id
 ) f) AS fills,
 ARRAY(SELECT row_to_json(c)::text FROM (
     SELECT * FROM us_execution_claims WHERE action_key=k.action_key
 ) c) AS claims,
 ARRAY(SELECT row_to_json(a)::text FROM (
     SELECT * FROM us_execution_attempts WHERE action_key=k.action_key ORDER BY attempt_no
 ) a) AS attempts,
 ARRAY(SELECT row_to_json(j)::text FROM (
     SELECT * FROM us_order_events WHERE client_order_key IN
         (SELECT client_order_key FROM us_execution_attempts WHERE action_key=k.action_key)
         OR client_order_key=k.client_order_key
         OR submit_attempt_id=k.attempt_id
     ORDER BY event_id
 ) j) AS events,
 ARRAY(SELECT row_to_json(s)::text FROM (
     SELECT * FROM us_profit_capture_lifecycle
      WHERE trade_date=CAST(k.trade_date AS date) AND symbol=k.symbol
        AND position_lifecycle_id=k.position_cycle_id AND stage=k.stage
      ORDER BY stage
 ) s) AS stages,
 EXISTS(SELECT 1 FROM us_orders WHERE client_order_key IN
     (SELECT client_order_key FROM us_execution_attempts WHERE action_key=k.action_key AND attempt_id<>k.attempt_id)) AS prior_order,
 EXISTS(SELECT 1 FROM us_fills WHERE client_order_key IN
     (SELECT client_order_key FROM us_execution_attempts WHERE action_key=k.action_key AND attempt_id<>k.attempt_id)) AS prior_fill
FROM input k
WHERE (SELECT COUNT(*) FROM active_epoch)=1
  AND k.trading_epoch_id=(SELECT MIN(trading_epoch_id) FROM active_epoch)
)
SELECT client_order_key,
       CASE WHEN CAST(:include_rows AS boolean) THEN row_to_json(snapshot)::text ELSE NULL END AS proof,
       encode(sha256(convert_to(row_to_json(snapshot)::text,'UTF8')),'hex') AS digest
FROM snapshot
""")


# The broader alias/client proof is intentionally separate from the existing TP query.
_NON_TP_SNAPSHOT = text("""
WITH input AS MATERIALIZED (
  SELECT * FROM jsonb_to_recordset(CAST(:keys AS jsonb)) AS k(
    action_key text, account_id text, trading_epoch_id text,
    portfolio_epoch_id text, position_cycle_id text, client_order_key text,
    attempt_id text, trade_date text, symbol text, stage text,
    broker_order_no text, quantity integer)
), active_epoch AS MATERIALIZED (
  SELECT trading_epoch_id FROM trading_epochs
   WHERE env='practice' AND account_id=:account_key AND status='ACTIVE'
), snapshot AS MATERIALIZED (
SELECT k.client_order_key,
 ARRAY(SELECT row_to_json(o)::text FROM (
     SELECT * FROM us_orders
      WHERE (trading_epoch_id=k.trading_epoch_id
        AND trade_date=CAST(k.trade_date AS date)
        AND (order_no=k.broker_order_no OR client_order_key=k.client_order_key
             OR (symbol=k.symbol AND
                 COALESCE(NULLIF(ltrim(btrim(order_no),'0'),''),'0')=
                 COALESCE(NULLIF(ltrim(btrim(k.broker_order_no),'0'),''),'0'))))
        OR (k.stage='' AND client_order_key=k.client_order_key)
      ORDER BY id
 ) o) AS orders,
 ARRAY(SELECT row_to_json(f)::text FROM (
     SELECT * FROM us_fills
      WHERE (trading_epoch_id=k.trading_epoch_id
        AND trade_date=CAST(k.trade_date AS date)
        AND (order_no=k.broker_order_no OR client_order_key=k.client_order_key
             OR (k.stage='' AND symbol=k.symbol AND
                 COALESCE(NULLIF(ltrim(btrim(order_no),'0'),''),'0')=
                 COALESCE(NULLIF(ltrim(btrim(k.broker_order_no),'0'),''),'0'))))
        OR (k.stage='' AND client_order_key=k.client_order_key)
      ORDER BY id
 ) f) AS fills,
 ARRAY(SELECT row_to_json(b)::text FROM (
     SELECT o.trade_date AS source_buy_trade_date, o.symbol, o.trading_epoch_id, o.account_id,
            o.portfolio_epoch_id, o.position_cycle_id, o.order_no, o.client_order_key,
            o.qty_requested AS order_qty, o.qty_filled AS order_filled, o.status AS order_status,
            i.qty AS intent_qty, f.qty AS fill_qty, f.filled_at,
            o.meta AS order_meta, i.meta AS intent_meta, f.meta AS fill_meta
       FROM us_orders o
       JOIN us_order_intents i
         ON i.trade_date=o.trade_date AND i.symbol=o.symbol AND i.client_order_key=o.client_order_key
        AND i.trading_epoch_id=o.trading_epoch_id AND i.account_id=o.account_id
        AND i.portfolio_epoch_id=o.portfolio_epoch_id AND i.position_cycle_id=o.position_cycle_id
       JOIN us_fills f
         ON f.trade_date=o.trade_date AND f.symbol=o.symbol AND f.side='BUY'
        AND f.order_no=o.order_no AND f.client_order_key=o.client_order_key
        AND f.trading_epoch_id=o.trading_epoch_id AND f.account_id=o.account_id
        AND f.portfolio_epoch_id=o.portfolio_epoch_id AND f.position_cycle_id=o.position_cycle_id
      WHERE k.stage='' AND o.trade_date<=CAST(k.trade_date AS date) AND o.symbol=k.symbol
        AND o.side='BUY' AND o.status IN ('FILLED','PARTIALLY_FILLED','CANCELLED')
        AND o.trading_epoch_id=k.trading_epoch_id AND o.account_id=k.account_id
        AND o.portfolio_epoch_id=k.portfolio_epoch_id AND o.position_cycle_id=k.position_cycle_id
        AND o.dry_run IS FALSE
      ORDER BY o.trade_date,o.id,f.id,i.id
      LIMIT 51
 ) b) AS original_buys,
 ARRAY(SELECT row_to_json(b)::text FROM (
      SELECT * FROM us_orders
       WHERE client_order_key=source.source_buy_key
          OR (source.source_buy_td=trade_date::text AND symbol=k.symbol AND source_order.order_no IS NOT NULL
              AND COALESCE(NULLIF(ltrim(btrim(order_no),'0'),''),'0')=
                  COALESCE(NULLIF(ltrim(btrim(source_order.order_no),'0'),''),'0'))
       ORDER BY id LIMIT 51
 ) b) AS source_buy_orders,
 ARRAY(SELECT row_to_json(b)::text FROM (
      SELECT * FROM us_order_intents WHERE client_order_key=source.source_buy_key
       ORDER BY id LIMIT 51
 ) b) AS source_buy_intents,
 ARRAY(SELECT row_to_json(b)::text FROM (
      SELECT * FROM us_fills
       WHERE client_order_key=source.source_buy_key
          OR (source.source_buy_td=trade_date::text AND symbol=k.symbol AND source_order.order_no IS NOT NULL
              AND COALESCE(NULLIF(ltrim(btrim(order_no),'0'),''),'0')=
                  COALESCE(NULLIF(ltrim(btrim(source_order.order_no),'0'),''),'0'))
       ORDER BY id LIMIT 51
 ) b) AS source_buy_fills,
 ARRAY(SELECT row_to_json(c)::text FROM (
     SELECT * FROM us_execution_claims WHERE action_key=k.action_key
 ) c) AS claims,
 ARRAY(SELECT row_to_json(a)::text FROM (
     SELECT * FROM us_execution_attempts WHERE action_key=k.action_key ORDER BY attempt_no
 ) a) AS attempts,
 ARRAY(SELECT row_to_json(j)::text FROM (
     SELECT * FROM us_order_events WHERE client_order_key IN
         (SELECT client_order_key FROM us_execution_attempts WHERE action_key=k.action_key)
         OR client_order_key=k.client_order_key
         OR submit_attempt_id=k.attempt_id
         OR (k.stage='' AND submit_attempt_id IN
              (SELECT attempt_id FROM us_execution_attempts WHERE action_key=k.action_key))
     ORDER BY event_id
 ) j) AS events,
 ARRAY(SELECT row_to_json(s)::text FROM (
     SELECT * FROM us_profit_capture_lifecycle
      WHERE trade_date=CAST(k.trade_date AS date) AND symbol=k.symbol
        AND position_lifecycle_id=k.position_cycle_id AND stage=k.stage
      ORDER BY stage
 ) s) AS stages,
 EXISTS(SELECT 1 FROM us_orders WHERE client_order_key IN
     (SELECT client_order_key FROM us_execution_attempts WHERE action_key=k.action_key AND attempt_id<>k.attempt_id)) AS prior_order,
 EXISTS(SELECT 1 FROM us_fills WHERE client_order_key IN
     (SELECT client_order_key FROM us_execution_attempts WHERE action_key=k.action_key AND attempt_id<>k.attempt_id)) AS prior_fill
FROM input k
LEFT JOIN LATERAL (
    SELECT meta->'us_original_buy_sst_v1'->>'source_buy_client_order_key' AS source_buy_key,
           meta->'us_original_buy_sst_v1'->>'source_buy_trade_date' AS source_buy_td
      FROM us_orders WHERE client_order_key=k.client_order_key AND trading_epoch_id=k.trading_epoch_id
         AND account_id=k.account_id AND portfolio_epoch_id=k.portfolio_epoch_id AND position_cycle_id=k.position_cycle_id
         AND trade_date=CAST(k.trade_date AS date) AND side='SELL'
      ORDER BY id LIMIT 1
) source ON TRUE
LEFT JOIN LATERAL (
    SELECT order_no FROM us_orders WHERE client_order_key=source.source_buy_key
      ORDER BY id LIMIT 1
) source_order ON TRUE
WHERE (SELECT COUNT(*) FROM active_epoch)=1
  AND k.trading_epoch_id=(SELECT MIN(trading_epoch_id) FROM active_epoch)
)
SELECT client_order_key,
       CASE WHEN CAST(:include_rows AS boolean) THEN row_to_json(snapshot)::text ELSE NULL END AS proof,
       encode(sha256(convert_to(row_to_json(snapshot)::text,'UTF8')),'hex') AS digest
FROM snapshot
""")


def _read(conn, items, *, include_rows=True):
    from trader.us.execution.stage4_non_tp_fill_witness import NonTpTerminalScope
    from trader.account_state import get_account_key, resolve_env_name
    env = resolve_env_name()
    account_key = get_account_key(env=env)
    account = hashlib.sha256(account_key.encode()).hexdigest()
    if env != "practice" or any(scope.account_id != account for scope, _, _ in items):
        return {}
    # Never change TP proof bytes/row shape due to mixed non-TP receipts.
    result = {}
    for generic, query in ((False, _SNAPSHOT), (True, _NON_TP_SNAPSHOT)):
        selected = [(scope, action, px) for scope, action, px in items
                    if isinstance(scope, NonTpTerminalScope) == generic]
        if not selected:
            continue
        keys = [dict(asdict(scope), action_key=action) for scope, action, _ in selected]
        rows = conn.execute(query, {"keys": json.dumps(keys), "account_key": account_key,
                                    "include_rows": include_rows}).mappings().all()
        projected = {str(row["client_order_key"]): {
            "digest":row["digest"], "proof":json.loads(row["proof"]) if row["proof"] is not None else None,
        } for row in rows}
        if len(rows) != len(keys) or len(projected) != len(keys) or set(result).intersection(projected):
            return {}
        result.update(projected)
    return result


def _scope_matches(row, scope):
    return all(str(row.get(key) or "") == str(value) for key, value in {
        "account_id": scope.account_id, "trading_epoch_id": scope.trading_epoch_id,
        "portfolio_epoch_id": scope.portfolio_epoch_id, "position_cycle_id": scope.position_cycle_id,
    }.items())


def _valid(row, scope, action, price):
    """Require a complete independently durable canonical terminal transaction."""
    if not row or row["prior_order"] or row["prior_fill"]:
        return False
    # Keep exact PostgreSQL JSON text in the stored digest (no lossy float
    # round-trip for money); decode only for independent eligibility checks.
    row = {**row, **{key: [json.loads(value, parse_float=Decimal) for value in row[key]]
                     for key in ("orders", "fills", "claims", "attempts", "events", "stages")}}
    orders = [r for r in row["orders"] if
              r.get("client_order_key") == scope.client_order_key
              or normalize_us_order_no(r.get("order_no")) == normalize_us_order_no(scope.broker_order_no)]
    if len(orders) != 1:
        return False
    order = orders[0]
    meta = order.get("meta")
    if (not _scope_matches(order, scope) or order.get("env") != "practice"
            or order.get("dry_run") is not False or order.get("symbol") != scope.symbol
            or order.get("side") != "SELL" or order.get("status") != "FILLED"
            or order.get("client_order_key") != scope.client_order_key
            or order.get("order_no") != scope.broker_order_no
            or order.get("trade_date") != scope.trade_date
            or order.get("qty_requested") != scope.quantity
            or order.get("qty_filled") != scope.quantity
            or _price(order.get("avg_price_usd")) != price or not _not_secondary_stage(order, meta)):
        return False
    if (meta.get("strategy_owner") != "US_STANDARD" or meta.get("execution_action_key") != action
            or meta.get("submit_attempt_id") != scope.attempt_id
            or meta.get("profit_capture_stage") != scope.stage
            or meta.get("position_lifecycle_id") != scope.position_cycle_id
            or meta.get("source_endpoint") != "KIS_INQUIRE_CCNL"
            or meta.get("is_synthetic") is not False):
        return False
    # Full fill accounting: no other active cumulative, synthetic or execution
    # row may be hidden behind a max() aggregate. A partial or conflicting
    # receipt cannot take this path.
    active = [r for r in row["fills"] if (r.get("meta") or {}).get("accounting_active") is not False]
    if len(active) != 1:
        return False
    f = active[0]; fm = f.get("meta") or {}
    if (not _scope_matches(f, scope) or f.get("trade_date") != scope.trade_date
            or f.get("symbol") != scope.symbol or f.get("side") != "SELL"
            or f.get("client_order_key") != scope.client_order_key
            or f.get("order_no") != scope.broker_order_no
            or f.get("qty") != scope.quantity or _price(f.get("price_usd")) != price
            or fm.get("fill_evidence_type") != "KIS_ORDER_CUMULATIVE_ACTUAL"
            or fm.get("is_synthetic") is not False
            or _qty(fm.get("cumulative_filled_qty")) != scope.quantity
            or _qty(fm.get("requested_qty")) != scope.quantity
            or _qty(fm.get("remaining_qty")) != 0):
        return False
    claims = row["claims"]; attempts = row["attempts"]
    if (len(claims) != 1 or not attempts or
            not claim_eligible(claims[0], scope, state="FILLED", observed_qty=scope.quantity, authoritative=True)
            or not attempt_eligible(attempts[-1], scope)
            or [a["attempt_no"] for a in attempts] != list(range(1, len(attempts)+1))
            or not all(type(a.get("requested_qty")) is int and a["requested_qty"] > 0 for a in attempts)):
        return False
    prior_keys = {a["client_order_key"] for a in attempts[:-1]}
    if not _prior_no_send(attempts[:-1], [e for e in row["events"] if e.get("client_order_key") in prior_keys], scope):
        return False
    stages = [s for s in row["stages"] if s.get("stage") == scope.stage]
    if (not all(s.get("trading_epoch_id") == scope.trading_epoch_id for s in row["stages"])
            or not _stage_done(stages, scope)):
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
        and e.get("profit_capture_stage") == scope.stage
        and e["payload"].get("economic_state_committed_visibility") == "POSTGRES_TRANSACTION_COMMIT")


def capture_after_atomic_settlement(conn, *, scope, action_key, price, order_meta):
    """Called inside the exact settlement transaction, after the outbox append.

    A failed optional capture uses a savepoint; it cannot roll back a valid
    canonical economic settlement or turn a failed write into success.
    """
    captured = _capture.get()
    from trader.us.execution.stage4_non_tp_fill_witness import (NonTpTerminalScope, classify_order, enabled, valid_economic_snapshot, legacy_broker_observation_fill)
    generic = isinstance(scope, NonTpTerminalScope)
    if captured is None or not (isinstance(scope, USCompletedFillScope) or (generic and enabled())):
        return
    if (not action_key or (generic and classify_order({}, order_meta) != scope.kind)
            or (not generic and not _not_secondary_stage({}, order_meta))):
        return
    try:
        with conn.begin_nested():
            px = _price(price)
            row = _read(conn, [(scope, action_key, px)]).get(scope.client_order_key)
            validator = valid_economic_snapshot if generic else _valid
            if row and validator(row["proof"], scope, action_key, px):
                captured.append(TerminalReceiptWitness(scope, action_key, str(px), row["digest"],
                    legacy_broker_observation=generic and legacy_broker_observation_fill(row["proof"],scope)))
    except Exception as exc:
        logger.warning("[US_STAGE4][TERMINAL_CAPTURE_UNAVAILABLE] type=%s", type(exc).__name__)


def _eligible_rows(rows, trade_date, *, allow_secondary=False):
    """A duplicate/unknown broker alias must not disappear in selective replay."""
    if not rows or len(rows) > 64:
        return {}
    alias = {}
    counts = {}
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            return {}
        symbol = str(row.get("symbol") or "").upper()
        no = normalize_us_order_no(row.get("order_no"))
        if not symbol or not no:
            return {}
        alias[index] = (symbol, no)
        counts[alias[index]] = counts.get(alias[index], 0) + 1
    return {index: ident for index, row in enumerate(rows)
            if counts[alias[index]] == 1
            and (ident := native_identity(row, trade_date, allow_secondary=allow_secondary)) is not None}


def _compatible_native(witness, row, trade_date):
    from trader.us.execution.stage4_non_tp_fill_witness import NonTpTerminalScope, source_compatible
    generic = isinstance(witness.scope, NonTpTerminalScope)
    if witness.legacy_broker_observation:
        # Distinct old commit proof must meet a stricter *current* CCNL
        # receipt completeness rule. Do not infer missing remaining/date.
        meta=row.get("meta") or {}
        if (not generic or row.get("trade_date")!=trade_date
                or str(row.get("status") or "").upper()!="FILLED"
                or row.get("remaining_qty") is None or meta.get("remaining_qty") is None
                or _qty(row["remaining_qty"]) != 0 or _qty(meta["remaining_qty"]) != 0):
            return False
    return (native_identity(row, trade_date, allow_secondary=generic) is not None
            and (not generic or source_compatible(witness.scope, row)))


def match_capture(captured, rows, trade_date):
    """Bind each atomically committed DB witness to its original native row."""
    from trader.us.execution.stage4_fill_memo import fills_digest
    from trader.us.execution.stage4_non_tp_fill_witness import NonTpTerminalScope
    candidates = _eligible_rows(rows, trade_date, allow_secondary=any(isinstance(w.scope, NonTpTerminalScope) for w in captured))
    if not candidates or not captured:
        return ()
    try:
        by_identity = {(w.scope.symbol, w.scope.broker_order_no, w.scope.quantity, _price(w.price)): w
                       for w in captured}
        if len(by_identity) != len(captured):
            return ()
        return tuple(replace(by_identity[ident], receipt_digest=fills_digest([rows[index]]))
                     for index, ident in candidates.items() if ident in by_identity
                     and _compatible_native(by_identity[ident], rows[index], trade_date))
    except (ValueError, TypeError, InvalidOperation):
        return ()


def _exclude_conflicting_symbol(items, rows):
    # A new/changed/unknown receipt for the same symbol can alter a stage
    # shared with another order. Let canonical persistence handle the entire
    # symbol group, rather than relying on proof captured before the change.
    others = {str(row.get("symbol") or "").upper()
              for index, row in enumerate(rows) if index not in items}
    if "" in others:
        return {}
    return {index: w for index, w in items.items() if w.scope.symbol not in others}


def verify_current_receipts(witnesses, rows, *, trade_date, scope):
    """Return only individually exact current witnesses; never a cached OK.

    Newly filled/partially corrected/new symbols are not replay-eligible.
    If the broker removes a formerly seen receipt or returns ambiguous source,
    discard the selective witness and use the full original recovery path.
    """
    from trader.us.execution.stage4_fill_memo import fills_digest
    if (not witnesses or scope.get("env") != "practice" or scope.get("market") != "US"
            or any(w.scope.trade_date != trade_date
                   or w.scope.account_id != scope.get("account_id")
                   or w.scope.trading_epoch_id != scope.get("trading_epoch_id") for w in witnesses)):
        return {}
    from trader.us.execution.stage4_non_tp_fill_witness import NonTpTerminalScope
    candidates = _eligible_rows(rows, trade_date, allow_secondary=any(isinstance(w.scope, NonTpTerminalScope) for w in witnesses))
    if not candidates:
        return {}
    aliases = {(str(row["symbol"]).upper(), normalize_us_order_no(row["order_no"]))
               for row in rows}
    if any((w.scope.symbol, normalize_us_order_no(w.scope.broker_order_no)) not in aliases for w in witnesses):
        return {}
    try:
        by_identity = {(w.scope.symbol, w.scope.broker_order_no, w.scope.quantity,
                        _price(w.price)): w for w in witnesses}
        matched = {index: by_identity[ident] for index, ident in candidates.items()
                   if ident in by_identity and by_identity[ident].receipt_digest == fills_digest([rows[index]])
                   and _compatible_native(by_identity[ident], rows[index], trade_date)}
        matched = _exclude_conflicting_symbol(matched, rows)
        if not matched:
            return {}
        from trader.us.db.repos import _get_engine_or_none
        engine = _get_engine_or_none()
        if engine is None:
            return {}
        with engine.begin() as conn:
            # The active account generation participates in this very same
            # statement, avoiding a split epoch/proof snapshot.
            current = _read(conn, [(w.scope, w.action_key, _price(w.price)) for w in matched.values()],
                            include_rows=False)
        # Exact same fully scoped rows, *including* immutable contract and
        # economics, every prior attempt/event and durable current TP/outbox.
        verified = {index: w for index,w in matched.items()
                    if (current.get(w.scope.client_order_key) or {}).get("digest") == w.state_digest}
        return _exclude_conflicting_symbol(verified, rows)
    except Exception as exc:
        logger.warning("[US_STAGE4][TERMINAL_VERIFY_UNAVAILABLE] type=%s", type(exc).__name__)
        return {}
