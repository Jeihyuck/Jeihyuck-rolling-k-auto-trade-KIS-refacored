"""Read-only historical PB1 UNCERTAIN symbol quarantine (KR practice).

An old unresolved claim is never declared filled, cancelled or safe to retry.
Scope is the authenticated account and active trading epoch; unrelated symbols
retain the ordinary current-day reconciliation and submit gates. Unknown or
ambiguous original identity is not evidence of a safe unrelated symbol.
"""
from __future__ import annotations

from datetime import date
import hashlib

import sqlalchemy as sa


def _code(value):
    raw = str(value or "").strip().removeprefix("A")
    return raw if len(raw) == 6 and raw.isascii() and raw.isdigit() and raw != "000000" else None


def prior_uncertain_codes(*, engine, scope, trade_date: date) -> frozenset[str]:
    if (
        scope is None or scope.env != "practice"
        or not scope.account_key or not scope.trading_epoch_id
        or type(trade_date) is not date
    ):
        raise ValueError("KR_HISTORICAL_QUARANTINE_SCOPE_UNPROVEN")
    query = sa.text("""
        SELECT c.action_key, c.action, c.lifecycle_id, a.attempt_id,
               a.client_order_key, o.order_id, o.code, o.side, o.strategy,
               o.position_cycle_id
          FROM execution_claims c
          LEFT JOIN execution_attempts a
            ON a.action_key = c.action_key AND a.attempt_id = c.active_attempt_id
          LEFT JOIN orders o
            ON o.client_order_key = a.client_order_key AND o.env = c.env
           AND o.trading_epoch_id = c.trading_epoch_id
         WHERE c.market = 'KR' AND c.env = :env
           AND c.account_id = :account_id AND c.trading_epoch_id = :epoch
           AND c.strategy_owner = 'PB1' AND c.action_state = 'UNCERTAIN'
           AND c.trade_date < :trade_date
    """)
    with engine.connect() as conn:
        rows = conn.execute(query, {
            "env": scope.env,
            "account_id": hashlib.sha256(scope.account_key.encode("utf-8")).hexdigest(),
            "epoch": str(scope.trading_epoch_id),
            "trade_date": trade_date,
        }).mappings().all()
    codes = set()
    seen = set()
    for row in rows:
        symbol = _code(row["code"])
        action = str(row["action"] or "")
        side = str(row["side"] or "")
        lifecycle = str(row["lifecycle_id"] or "")
        if (
            not row["action_key"] or row["action_key"] in seen
            or not row["attempt_id"] or not row["client_order_key"] or not row["order_id"]
            or not symbol or symbol == "122630"
            or row["strategy"] not in {"pb1_pullback_close", "pb1_pullback_am"}
            or side not in {"BUY", "SELL"} or not action.startswith(side)
            or (side == "BUY" and (
                not lifecycle.startswith("PB1_ENTRY:") or lifecycle.split(":")[-1] != symbol
            ))
            or (side == "SELL" and (not lifecycle or lifecycle != str(row["position_cycle_id"] or "")))
        ):
            raise ValueError("KR_HISTORICAL_QUARANTINE_IDENTITY_UNPROVEN")
        seen.add(row["action_key"])
        codes.add(symbol)
    return frozenset(codes)


def prior_uncertain_submit_reason(*, engine, kis, env, trade_date, code) -> str | None:
    """A veto only; None is NOT order authorization."""
    from trader.kr.recovery_scope_20261104 import resolve_kr_recovery_scope

    try:
        scope = resolve_kr_recovery_scope(engine=engine, env=env, kis=kis)
        symbol = _code(code)
        if not symbol:
            return "KR_HISTORICAL_QUARANTINE_SYMBOL_INVALID"
        codes = prior_uncertain_codes(engine=engine, scope=scope, trade_date=trade_date)
        if symbol in codes:
            return "KR_HISTORICAL_UNCERTAIN_SYMBOL"
        return None
    except Exception:
        import logging
        logging.getLogger(__name__).exception(
            "[KR_HISTORICAL_QUARANTINE][UNVERIFIED] action=BLOCK_SUBMIT"
        )
        return "KR_HISTORICAL_QUARANTINE_UNVERIFIED"
