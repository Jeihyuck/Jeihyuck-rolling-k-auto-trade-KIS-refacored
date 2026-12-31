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
from .close_order_review import valid_local_no_send
from .original_ack_identity import original_ack_aliases
from trader.settlement.schema import applications, evidence


@dataclass(frozen=True)
class SideActivity:
    reserved: int = 0
    possible_dispatch: int = 0
    acknowledged: int = 0
    filled_orders: int = 0
    filled_qty: int = 0
    locally_proven_no_transport: int = 0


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
    b, n, c, h = g.binding, g.local_no_send, g.cancel_proofs, g.custody
    account = sha256(scope.account.encode()).hexdigest()
    peer = k.alias("activity_peer_ack")
    # The raw ACK unique constraint does not cover zero-padded US aliases.
    # Detect a conflicting original outside the supplied manifest too, in
    # the same statement snapshot; do not rewrite either original ID.
    peer_conflict = (sa.exists(sa.select(1).select_from(peer).where(
        peer.c.attempt_id != k.c.attempt_id,
        peer.c.market == k.c.market, peer.c.account == k.c.account,
        peer.c.trade_date == k.c.trade_date, peer.c.exchange == k.c.exchange,
        sa.func.length(peer.c.broker_order_no) <= 20,
        sa.func.ltrim(peer.c.broker_order_no, "0") == sa.func.ltrim(k.c.broker_order_no, "0")
    )).correlate(k) if scope.market == "US" else sa.literal(False))

    def project(r, side, requested, filled, *, detailed):
        detail = ()
        if detailed:
            # All proof and contradictory evidence are projected from the
            # same statement snapshot. No authorizations or writes result.
            detail = (
                r.c.terminal, r.c.writer_term.label("reservation_term"),
                (r.c.native_economics_mode if side=="SELL" else sa.null()).label("native_economics_mode"),
                a.c.lifecycle_id, a.c.active_attempt_id,
                t.c.attempt_no, t.c.attempt_state,
                t.c.action_key.label("attempt_action_key"),
                sa.func.coalesce(k.c.trade_date,n.c.trade_date,a.c.trade_date).label("trade_date"),
                *(col.label("no_send_"+col.name) for col in n.c if col.name!="attempt_id"),
                j.c.attempt_id.label("dispatch_attempt"), j.c.status.label("dispatch_status"),
                j.c.action_key.label("dispatch_action"),j.c.writer_term.label("dispatch_term"),
                j.c.snapshot_id.label("dispatch_snapshot"),j.c.token_digest.label("dispatch_token"),
                c.c.market.label("cancel_market"),
                sa.exists(sa.select(g.receipts.c.attempt_id).where(
                    g.receipts.c.attempt_id==r.c.attempt_id)).label("has_receipt"),
                *(sa.exists(sa.select(table.c.settlement_key).where(
                    table.c.market==r.c.market,table.c.account_scope==r.c.account,
                    table.c.client_order_key==r.c.client_key)).label("has_"+label)
                  for table,label in ((evidence,"economic_evidence"),(applications,"economic_application"))),
                sa.exists(sa.select(h.c.symbol).where(h.c.market==r.c.market,h.c.account==r.c.account,h.c.symbol==r.c.symbol,h.c.uncertain_reason=="LOCAL_NO_SEND_ACK_CONFLICT")).label("late_ack_conflict"))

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
            k.c.broker_order_no, k.c.proof_digest, peer_conflict.label("numeric_peer_conflict"),
            j.c.attempt_id.label("dispatch_id"),
            n.c.attempt_id.label("no_send_attempt_id"), *detail)
            .select_from(r.outerjoin(a, r.c.action_key == a.c.action_key)
                .outerjoin(t, r.c.attempt_id == t.c.attempt_id)
                .outerjoin(k, r.c.attempt_id == k.c.attempt_id)
                .outerjoin(j, r.c.attempt_id == j.c.attempt_id)
                .outerjoin(n, r.c.attempt_id == n.c.attempt_id)
                .outerjoin(c, r.c.attempt_id == c.c.attempt_id))
            .where(r.c.market == scope.market, r.c.account == account, r.c.attempt_id.in_(attempt_ids)))

    def query(detailed=False):
        return sa.union_all(project(g.reservations,"SELL",g.reservations.c.requested,g.reservations.c.filled,detailed=detailed),
            project(buy_gate.reserved,"BUY",buy_gate.reserved.c.qty,buy_gate.reserved.c.filled_qty,detailed=detailed))

    # Preserve the one-SELECT normal report. Local denial proof must include
    # the economic tables; lightweight test stores without them remain
    # unverified rather than pretending absence of those tables is evidence.
    detailed = False
    with g.engine.connect() as conn:
        rows = conn.execute(query()).mappings().all()
        if any(r["no_send_attempt_id"] is not None for r in rows):
            inspector=sa.inspect(conn)
            if all(inspector.has_table(table.name,schema=table.schema) for table in (applications,evidence)):
                # Discard the initial projection. Re-read the entire manifest
                # in ONE statement so no fill / denial race mixes snapshots.
                rows=conn.execute(query(True)).mappings().all()
                detailed=True
    by_id = {}
    for row in rows:
        by_id.setdefault(row["attempt_id"], []).append(row)
    counts = {"BUY": [0, 0, 0, 0, 0, 0], "SELL": [0, 0, 0, 0, 0, 0]}
    owners = ("PB1", "KR_INFINITE") if scope.market == "KR" else ("US_STANDARD", "TQQQ_INFINITE")
    owner_counts = {owner: {"BUY": [0, 0, 0, 0, 0, 0], "SELL": [0, 0, 0, 0, 0, 0]} for owner in owners}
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
                or (r["ack_date"] or (r.get("trade_date") if detailed else None) or r["claim_date"]) != scope.trading_date):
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
        if r["no_send_attempt_id"] is not None:
            # A retired consumed permit is not a dispatched order. A bare
            # marker, contradictory ACK/fill, or missing evidence stays
            # REVIEW_REQUIRED (and any consumed permit remains possible).
            if detailed and not r["late_ack_conflict"] and valid_local_no_send(
                    dict(r,has_binding=r["owner_bound"]),scope,account,
                    ledger_conflict=r["has_economic_evidence"] or r["has_economic_application"]):
                add(5)
            else:
                add(1,int(r["dispatch_id"] is not None))
                unknown += 1
            continue
        add(1, int(r["dispatch_id"] is not None))
        if r["ack_market"] is None:
            if r["filled"] or r["cumulative_filled_qty"] not in (None, 0) or r["dispatch_id"] is not None:
                unknown += 1
            continue
        if (r["ack_market"] != scope.market or r["ack_account"] != account or r["ack_symbol"] != r["symbol"]
                or r["ack_side"] != side or r["ack_client"] != r["client_key"]
                or r["ack_date"] != scope.trading_date or not r["broker_order_no"] or not r["proof_digest"]
                or (r["numeric_peer_conflict"] and len(original_ack_aliases(scope.market, r["broker_order_no"])) > 1)):
            unknown += 1
            continue
        add(2)
        # Zero in the reservation is not proof of zero broker fills. Compare
        # both persisted attempt-level quantities even on the zero path.
        # The ACK itself remains verified; uncertain economics is not counted.
        if (type(r["requested"]) is not int or type(r["filled"]) is not int
                or not 0 <= r["filled"] <= r["requested"] or r["requested"] <= 0
                or type(r["cumulative_filled_qty"]) is not int
                or r["cumulative_filled_qty"] != r["filled"]
                or (r["filled"] > 0 and r["authoritative"] is not True)):
            unknown += 1
            continue
        if r["filled"]:
            add(3)
            add(4, r["filled"])
    buy, sell = (SideActivity(*counts[x]) for x in ("BUY", "SELL"))
    state = ("REVIEW_REQUIRED" if unknown else "CONFIRMED_ORDER_ACTIVITY"
             if buy.acknowledged or sell.acknowledged else "RESERVED_ONLY")
    by_owner = tuple(OwnerActivity(owner, SideActivity(*owner_counts[owner]["BUY"]),
                                   SideActivity(*owner_counts[owner]["SELL"])) for owner in owners)
    return AttemptActivity(state, buy, sell, unknown, by_owner)
