"""Isolated, read-only attempt activity; not a broker or session acceptance proof.

A caller supplies the exact attempts it wants to review. Late receipts update
the same attempt, not the tick that happens to reconcile them. PB1 and dedicated
strategy ownership must be bound, never inferred from a symbol or common mirror. Missing IDs
are unknown, never zero. No query is added to the decision/dispatch lanes.
"""
from dataclasses import dataclass
from hashlib import sha256
import sqlalchemy as sa
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway
from .buy_cash_gate import IsolatedBuyCashGate


@dataclass(frozen=True)
class SideActivity:
    reserved: int = 0
    possible_dispatch: int = 0
    acknowledged: int = 0
    filled_orders: int = 0
    filled_qty: int = 0


@dataclass(frozen=True)
class OwnerActivity:
    owner: str
    buy: SideActivity
    sell: SideActivity


@dataclass(frozen=True)
class AttemptActivity:
    state: str
    buy: SideActivity
    sell: SideActivity
    unknown: int
    owners: tuple[OwnerActivity, ...] = ()


def inspect_attempt_activity(gateway, buy_gate, *, scope, attempt_ids):
    if (not isinstance(gateway, IsolatedReservationGateway)
            or not isinstance(buy_gate, IsolatedBuyCashGate) or buy_gate.g is not gateway
            or not isinstance(scope, Scope) or not isinstance(attempt_ids, tuple)
            or len(attempt_ids) > 100 or any(not isinstance(i, str) or not i for i in attempt_ids)
            or len(set(attempt_ids)) != len(attempt_ids)):
        raise ValueError("bounded exact isolated attempt manifest required")
    if not attempt_ids:
        return AttemptActivity("NO_MANIFEST", SideActivity(), SideActivity(), 0)
    g = gateway
    a, t, k, j = g.actions, g.attempts, g.ack_bindings, g.dispatch_journal
    b = g.binding
    account = sha256(scope.account.encode()).hexdigest()

    def project(r, side, requested, filled):
        return (sa.select(r.c.attempt_id, r.c.symbol, r.c.client_key, r.c.action_key,
            requested.label("requested"), filled.label("filled"), sa.literal(side).label("side"),
            a.c.env, a.c.market.label("claim_market"), a.c.account_id, a.c.trading_epoch_id,
            a.c.trade_date.label("claim_date"), a.c.action, a.c.strategy_owner,
            sa.exists(sa.select(b.c.symbol).where(b.c.market == r.c.market,
                b.c.account == r.c.account, b.c.epoch == a.c.trading_epoch_id,
                b.c.owner == a.c.strategy_owner, b.c.lifecycle == a.c.lifecycle_id,
                b.c.symbol == r.c.symbol)).label("owner_bound"),
            t.c.action_key.label("attempt_action"),
            t.c.requested_qty, t.c.client_order_key, t.c.cumulative_filled_qty, t.c.authoritative,
            k.c.market.label("ack_market"), k.c.account.label("ack_account"), k.c.symbol.label("ack_symbol"),
            k.c.side.label("ack_side"), k.c.client_key.label("ack_client"), k.c.trade_date.label("ack_date"),
            k.c.broker_order_no, k.c.proof_digest, j.c.attempt_id.label("dispatch_id"))
            .select_from(r.outerjoin(a, r.c.action_key == a.c.action_key)
                .outerjoin(t, r.c.attempt_id == t.c.attempt_id)
                .outerjoin(k, r.c.attempt_id == k.c.attempt_id)
                .outerjoin(j, r.c.attempt_id == j.c.attempt_id))
            .where(r.c.market == scope.market, r.c.account == account, r.c.attempt_id.in_(attempt_ids)))

    query = sa.union_all(project(g.reservations, "SELL", g.reservations.c.requested, g.reservations.c.filled),
                         project(buy_gate.reserved, "BUY", buy_gate.reserved.c.qty, buy_gate.reserved.c.filled_qty))
    # One SELECT yields a consistent snapshot even while other attempts settle.
    with g.engine.connect() as conn:
        rows = conn.execute(query).mappings().all()
    by_id = {}
    for row in rows:
        by_id.setdefault(row["attempt_id"], []).append(row)
    counts = {"BUY": [0, 0, 0, 0, 0], "SELL": [0, 0, 0, 0, 0]}
    owners = ("PB1", "KR_INFINITE") if scope.market == "KR" else ("US_STANDARD", "TQQQ_INFINITE")
    owner_counts = {owner: {"BUY": [0, 0, 0, 0, 0], "SELL": [0, 0, 0, 0, 0]} for owner in owners}
    unknown = 0
    for attempt in attempt_ids:
        matches = by_id.get(attempt, ())
        if len(matches) != 1:
            unknown += 1
            continue
        r = matches[0]
        side = r["side"]
        if (r["env"] != "practice" or r["claim_market"] != scope.market or r["account_id"] != account
                or r["trading_epoch_id"] != scope.epoch
                or not isinstance(r["action"], str) or not r["action"]
                or r["attempt_action"] != r["action_key"] or r["requested_qty"] != r["requested"]
                or r["client_order_key"] != r["client_key"]
                or (r["ack_date"] or r["claim_date"]) != scope.trading_date):
            unknown += 1
            continue
        owner = r["strategy_owner"]
        if owner not in owner_counts or r["owner_bound"] is not True:
            unknown += 1
            continue
        def add(i, n=1):
            counts[side][i] += n
            owner_counts[owner][side][i] += n
        add(0)
        add(1, int(r["dispatch_id"] is not None))
        if r["ack_market"] is None:
            if r["filled"] or r["dispatch_id"] is not None:
                unknown += 1
            continue
        if (r["ack_market"] != scope.market or r["ack_account"] != account or r["ack_symbol"] != r["symbol"]
                or r["ack_side"] != side or r["ack_client"] != r["client_key"]
                or r["ack_date"] != scope.trading_date or not r["broker_order_no"] or not r["proof_digest"]):
            unknown += 1
            continue
        add(2)
        if r["filled"]:
            if r["authoritative"] is not True or r["cumulative_filled_qty"] != r["filled"]:
                unknown += 1
                continue
            add(3)
            add(4, r["filled"])
    buy, sell = (SideActivity(*counts[x]) for x in ("BUY", "SELL"))
    state = ("REVIEW_REQUIRED" if unknown else "CONFIRMED_ORDER_ACTIVITY"
             if buy.acknowledged or sell.acknowledged else "RESERVED_ONLY")
    by_owner = tuple(OwnerActivity(owner, SideActivity(*owner_counts[owner]["BUY"]),
                                   SideActivity(*owner_counts[owner]["SELL"])) for owner in owners)
    return AttemptActivity(state, buy, sell, unknown, by_owner)
