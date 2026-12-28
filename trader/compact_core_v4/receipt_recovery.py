"""Read-only restart discovery for durable, not-yet-applied receipts.

A page is a candidate list, not authority to apply or send an order.
Existing market receipt runtimes must revalidate each digest and original
evidence. The caller starts a new scan after the last page, so late arrivals
behind the cursor remain discoverable. Out-of-scope debt remains visible.
"""
from dataclasses import dataclass
from hashlib import sha256

import sqlalchemy as sa

from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway
from .settlement_inbox import _digest


@dataclass(frozen=True)
class ReceiptRecoveryCursor:
    scope: Scope
    after_attempt: str


@dataclass(frozen=True)
class ReceiptCandidate:
    digest: str
    side: str
    cumulative_qty: int


@dataclass(frozen=True)
class ReceiptRecoveryAttempt:
    attempt_id: str
    status: str
    receipts: tuple[ReceiptCandidate, ...] = ()


@dataclass(frozen=True)
class ReceiptRecoveryPage:
    attempts: tuple[ReceiptRecoveryAttempt, ...]
    next_cursor: ReceiptRecoveryCursor | None


def _review(attempt, rows, scope, account):
    if any(r["state"] == "CONFLICT" for r in rows):
        return ReceiptRecoveryAttempt(attempt, "REVIEW_CONFLICT")
    candidates = []
    order_identity = None
    try:
        for row in rows:
            body = row["body"]
            identity = body["identity"]
            obs = body["observation"]
            if (_digest(body) != row["digest"] or body["attempt_id"] != attempt
                    or body["symbol"] != row["symbol"] or identity["market"] != scope.market
                    or identity["account_id"] != account or identity["env"] != "practice"):
                raise ValueError("receipt identity mismatch")
            if (identity["trade_date"] != scope.trading_date.isoformat()
                    or identity["trading_epoch_id"] != scope.epoch):
                return ReceiptRecoveryAttempt(attempt, "REVIEW_HISTORICAL_SCOPE")
            side, qty, requested = obs["side"], obs["cumulative_qty"], obs["requested_qty"]
            if (obs["market"] != scope.market or obs["account_scope"] != account
                    or obs["env"] != "practice" or obs["trading_epoch_id"] != scope.epoch
                    or obs["broker_trade_date"] != identity["trade_date"]
                    or obs["strategy_owner"] != identity["strategy_owner"]
                    or obs["position_cycle_id"] != identity["lifecycle_id"]
                    or obs["currency"] != ("KRW" if scope.market == "KR" else "USD")
                    or side not in ("BUY", "SELL") or type(qty) is not int
                    or type(requested) is not int or not 0 < qty <= requested):
                raise ValueError("receipt economics mismatch")
            key = (identity, row["symbol"], side, requested, obs["client_order_key"],
                   obs["broker_order_no"], obs["exchange"])
            if not all(isinstance(v, str) and v for v in key[4:]):
                raise ValueError("missing original order identity")
            if order_identity is not None and key != order_identity:
                raise ValueError("mixed attempt")
            order_identity = key
            candidates.append(ReceiptCandidate(row["digest"], side, qty))
        if len({r.cumulative_qty for r in candidates}) != len(candidates):
            return ReceiptRecoveryAttempt(attempt, "REVIEW_AMBIGUOUS_CUMULATIVE")
    except (KeyError, TypeError, ValueError, AttributeError):
        return ReceiptRecoveryAttempt(attempt, "REVIEW_INVALID_RECEIPT")
    return ReceiptRecoveryAttempt(attempt, "READY_FOR_REVALIDATION",
                                  tuple(sorted(candidates, key=lambda r: r.cumulative_qty)))


def discover_pending_receipts(gateway, scope, *, cursor=None, attempt_limit=4, receipt_limit=32):
    """Bound work by attempts and rows; never split a large ambiguous attempt.

    The query is account/market scoped, including historical debts so that
    they cannot be silently lost. A historical scope needs its own review.
    PENDING and CONFLICT remain unchanged; APPLIED receipts never reenter this
    discovery path. Concurrent arrival can require another scan; a candidate
    list is not a transactionally locked or verified settlement snapshot.
    """
    if not isinstance(gateway, IsolatedReservationGateway) or not isinstance(scope, Scope):
        raise ValueError("isolated gateway and scope required")
    if (type(attempt_limit) is not int or not 1 <= attempt_limit <= 32
            or type(receipt_limit) is not int or not 1 <= receipt_limit <= 128):
        raise ValueError("bounded recovery page required")
    if cursor is not None and (not isinstance(cursor, ReceiptRecoveryCursor)
            or cursor.scope != scope or not isinstance(cursor.after_attempt, str)):
        raise ValueError("recovery cursor scope mismatch")
    account = sha256(scope.account.encode()).hexdigest()
    r = gateway.receipts
    predicate = (r.c.market == scope.market, r.c.account == account,
                 r.c.state.in_(("PENDING", "CONFLICT")))
    query = sa.select(r.c.attempt_id).where(*predicate)
    if cursor is not None:
        query = query.where(r.c.attempt_id > cursor.after_attempt)
    query = query.distinct().order_by(r.c.attempt_id).limit(attempt_limit + 1)
    results = []
    with gateway.engine.connect() as c:
        ids = c.execute(query).scalars().all()
        for attempt in ids[:attempt_limit]:
            rows = c.execute(sa.select(r).where(*predicate, r.c.attempt_id == attempt)
                             .order_by(r.c.digest).limit(receipt_limit + 1)).mappings().all()
            if len(rows) > receipt_limit:
                results.append(ReceiptRecoveryAttempt(attempt, "REVIEW_RECEIPT_LIMIT"))
            elif rows:
                results.append(_review(attempt, rows, scope, account))
            else:
                results.append(ReceiptRecoveryAttempt(attempt, "RECHECK_CONCURRENT_CHANGE"))
    next_cursor = ReceiptRecoveryCursor(scope, ids[attempt_limit - 1]) if len(ids) > attempt_limit else None
    return ReceiptRecoveryPage(tuple(results), next_cursor)
