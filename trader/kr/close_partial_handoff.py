"""Isolated candidate for bounded close reconciliation; no order entry calls."""
from collections.abc import Mapping
from datetime import datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo

import sqlalchemy as sa
from functools import partial
from trader.kr.close_partial_probe import probe_partial_close
from trader.db.schema import schema_for_engine
from trader.kr.recovery_scope_20261104 import scoped_portfolio_predicates
from trader.reconcile_kis import reconcile_today

KST = ZoneInfo("Asia/Seoul")


def load_candidates(engine, scope, day, accepted_ids):
    """Read only exact current-invocation order IDs, not the whole account."""
    if scope.env != "practice" or not accepted_ids:
        return []
    schema = schema_for_engine(engine)
    o, p = schema.orders, schema.portfolio_epochs
    start = datetime.combine(day, time.min, KST).astimezone(timezone.utc)
    with engine.connect() as conn:
        return [dict(row) for row in conn.execute(sa.select(o).join(
            p, p.c.portfolio_epoch_id == o.c.portfolio_epoch_id).where(
                *scoped_portfolio_predicates(schema, scope),
                p.c.strategy == "pb1_pullback_close",
                o.c.trading_epoch_id == scope.trading_epoch_id, o.c.env == "practice",
                o.c.strategy == "pb1_pullback_close", o.c.side == "SELL",
                o.c.stage == "CLOSE_POLICY", o.c.status == "PARTIAL_FILLED",
                o.c.order_id.in_(accepted_ids), o.c.created_at >= start,
                o.c.created_at < start + timedelta(days=1),
            ).order_by(o.c.created_at, o.c.order_id)).mappings()]


def reconcile_partial_close_once(*, engine, kis, ctx, scope, day,
                                 accepted_ids, remaining_seconds):
    # Keep the first candidate small. Skip overlength inputs rather than
    # silently treating a truncated set or a positive probe as account truth.
    if (getattr(ctx, "env", None) != "practice"
            or getattr(ctx, "strategy", None) != "pb1_pullback_close"
            or getattr(scope, "env", None) != "practice"
            or type(accepted_ids) not in (list, tuple) or not 1 <= len(accepted_ids) <= 32
            or not all(type(x) is str and x for x in accepted_ids)):
        return "NOT_ELIGIBLE"
    if not remaining_seconds() >= 20:
        return "BUDGET_DEFERRED"
    orders = load_candidates(engine, scope, day, accepted_ids)
    if not orders:
        return "NO_SCOPED_PARTIAL"
    order = orders[0]
    response = order.get("response_json") or {}
    if not isinstance(response, Mapping):
        return "NOT_ELIGIBLE"
    if not remaining_seconds() >= 20:
        return "BUDGET_DEFERRED"
    result, proof = probe_partial_close(
        order=order, scope=scope, day=day,
        stored_qty=response.get("confirmed_fill_qty"),
        stored_amount=response.get("confirmed_fill_notional"),
        query=partial(kis.inquire_daily_ccld, require_shared_budget=True),
    )
    if proof is None:
        return result
    if not remaining_seconds() >= 10:
        return "BUDGET_DEFERRED"
    ident, raw = proof["scope"], proof["raw"]
    outcome = reconcile_today(engine=engine, kis=kis, ctx=ctx, trade_date=day,
        target_ack=(ident["code"], "SELL", str(raw["odno"]), ident["client_order_key"]),
        _inbox_evidence=(ident, raw))
    return "APPLIED" if outcome.get("ok") else "APPLY_UNVERIFIED"
