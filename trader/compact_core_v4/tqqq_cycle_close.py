"""Record an exact completed TQQQ lifecycle without creating a new order.

A complete original broker order/cash snapshot already accepted by the
account-wide SELL cash gate must include this exact terminal receipt. Zero
custody alone cannot close a cycle. The historical BUY ledger is immutable.
"""
from dataclasses import asdict
from hashlib import sha256
import sqlalchemy as sa
from .decision_payload import _dump
from .settlement_inbox import _digest
from .us_sell_cash_refresh import USSellCashProof, _json
from .close_order_review import _valid,FinalOrderSnapshot
from .close_review import _proof_valid,FinalBrokerSnapshot
from .decision_events import Scope
from .buy_cash_gate import _micros
from .tqqq_exit_ledger import terminal_exit


def complete_cycle(buy,*,scope,writer_term,now,cycle,proof,outcomes,events):
    if (not isinstance(cycle,str) or not cycle or type(proof) is not USSellCashProof
        or not isinstance(scope,Scope) or type(writer_term) is not int or writer_term<1
        or not isinstance(proof.original_orders,FinalOrderSnapshot) or not isinstance(proof.broker_snapshot,FinalBrokerSnapshot)
        or proof.scope!=scope or scope.market!="US" or proof.writer_term!=writer_term
        or not _valid(proof.original_orders,scope,proof.original_orders.observed_at,now)
        or not _proof_valid(proof.broker_snapshot,proof.original_orders.observed_at,now,scope)):
        return "TQQQ_CLOSE_ORIGINAL_EVIDENCE_UNPROVEN"
    key=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
    g=buy.g;t=buy.tqqq_cycle_close;k={**key,"epoch":scope.epoch,"cycle":cycle}
    pd=_digest(_json(asdict(proof)))
    with g.engine.begin() as db:
        writer=g._locked(db,g.writer,key,"term")
        cash=g._locked(db,buy.cash,key,"spendable_micros")
        custody=g._locked(db,g.custody,{**key,"symbol":"TQQQ"},"holding")
        if (writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term
            or cash is None or cash["epoch"]!=scope.epoch or cash["uncertain"] or cash["snapshot_id"]!=proof.snapshot_id
            or cash["revision"]!=proof.revision+1 or cash["spendable_micros"]!=_micros(proof.broker_snapshot.spendable,"USD")
            or custody is None or custody["uncertain"]
            or custody["holding"]!=0 or custody["orderable"]!=0
            or any(h.symbol=="TQQQ" and (h.holding or h.orderable) for h in proof.broker_snapshot.holdings)):
            return "TQQQ_CLOSE_CASH_OR_CUSTODY_UNPROVEN"
        binding=db.execute(sa.select(g.binding.c.symbol).where(g._where(g.binding,{**key,"epoch":scope.epoch,
            "owner":"TQQQ_INFINITE","lifecycle":cycle}))).scalar_one_or_none()
        if binding!="TQQQ":return "TQQQ_CLOSE_CYCLE_UNPROVEN"
        applied=db.execute(sa.select(buy.sell_cash_refreshes).where(g._where(buy.sell_cash_refreshes,key),
            buy.sell_cash_refreshes.c.snapshot_id==proof.snapshot_id)).mappings().one_or_none()
        if (applied is None or applied["proof_digest"]!=pd or applied["source_digest"]!=proof.broker_snapshot.source_digest
                or applied["previous_snapshot_id"]!=proof.previous_snapshot_id):
            return "TQQQ_CLOSE_CASH_PROOF_NOT_APPLIED"
        final=terminal_exit(db,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
        if final.status!="TQQQ_TERMINAL_EXIT_VERIFIED" or final.day!=scope.trading_date:
            return "TQQQ_CLOSE_TERMINAL_RECEIPT_UNPROVEN"
        originals=[o for o in proof.original_orders.orders if o.symbol=="TQQQ" and o.side=="SELL"
            and o.broker_order_no==final.broker_order_no and o.requested==o.filled==final.qty and o.cancelled==o.open_qty==0]
        if len(originals)!=1:return "TQQQ_CLOSE_TERMINAL_ORDER_UNPROVEN"
        values=dict(exit_day=final.day,exit_attempt=final.attempt_id,exit_digest=final.digest,
            cash_snapshot_id=proof.snapshot_id,cash_proof_digest=pd,custody_snapshot_id=custody["snapshot_id"],custody_revision=custody["revision"])
        digest=sha256(_dump({**k,**values,"exit_day":final.day.isoformat()}).encode()).hexdigest()
        row=db.execute(sa.select(t).where(g._where(t,k))).mappings().one_or_none()
        if row is not None:return "TQQQ_CYCLE_CLOSE_ALREADY_PROVEN" if row["close_digest"]==digest and all(row[v]==x for v,x in values.items()) else "TQQQ_CYCLE_CLOSE_CONFLICT"
        db.execute(t.insert().values(**k,**values,close_digest=digest))
    return "TQQQ_CYCLE_COMPLETE_NO_ORDER_AUTHORITY"


def verified_close_history(db,buy,*,scope,cycle,exit_day,outcomes,events):
    """Bounded original terminal receipt and immutable close/cash journal."""
    from datetime import date
    if (not isinstance(scope,Scope) or scope.market!="US" or type(exit_day) is not date or exit_day>=scope.trading_date
            or not isinstance(cycle,str) or not cycle):return None
    key=dict(market="US",account=sha256(scope.account.encode()).hexdigest());g=buy.g;t=buy.tqqq_cycle_close
    k={**key,"epoch":scope.epoch,"cycle":cycle}
    row=db.execute(sa.select(t).where(g._where(t,k))).mappings().one_or_none()
    if row is None or row["exit_day"]!=exit_day:return None
    values={name:row[name] for name in ("exit_day","exit_attempt","exit_digest","cash_snapshot_id","cash_proof_digest","custody_snapshot_id","custody_revision")}
    digest=sha256(_dump({**k,**values,"exit_day":exit_day.isoformat()}).encode()).hexdigest()
    if digest!=row["close_digest"]:return None
    cash_journal=db.execute(sa.select(buy.sell_cash_refreshes.c.proof_digest).where(g._where(buy.sell_cash_refreshes,key),
        buy.sell_cash_refreshes.c.snapshot_id==row["cash_snapshot_id"])).scalar_one_or_none()
    if cash_journal!=row["cash_proof_digest"]:return None
    final=terminal_exit(db,g,scope=scope,cycle=cycle,outcomes=outcomes,events=events)
    if (final.status!="TQQQ_TERMINAL_EXIT_VERIFIED" or final.day!=exit_day
        or final.attempt_id!=row["exit_attempt"] or final.digest!=row["exit_digest"]):return None
    return digest


def verified_completed_cycle(db,buy,*,scope,cycle,exit_day,cash_snapshot_id,custody_snapshot_id,outcomes,events,own_attempt_id=None):
    """Return immutable prior close digest only for a later, zero-custody cycle.

    Call under the account writer lock. This is evidence, not a BUY permit.
    Current cash/custody may have refreshed since the terminal session; the
    historical cash journal and original SELL receipt still must match.
    """
    digest=verified_close_history(db,buy,scope=scope,cycle=cycle,exit_day=exit_day,outcomes=outcomes,events=events)
    if digest is None:return None
    key=dict(market="US",account=sha256(scope.account.encode()).hexdigest());g=buy.g
    cash=g._locked(db,buy.cash,key,"spendable_micros");custody=g._locked(db,g.custody,{**key,"symbol":"TQQQ"},"holding")
    if (cash is None or cash["epoch"]!=scope.epoch or cash["uncertain"]
        or cash["snapshot_id"]!=cash_snapshot_id or custody is None or custody["uncertain"] or custody["holding"]!=0
        or custody["orderable"]!=0 or custody["snapshot_id"]!=custody_snapshot_id):return None
    # Do not use a historic zero-balance proof while another lifecycle has
    # an unresolved BUY/SELL or an unprocessed native receipt on this symbol.
    physical={**key,"symbol":"TQQQ"}
    for table in (g.reservations,buy.reserved):
        if db.execute(sa.select(table.c.attempt_id).where(g._where(table,physical),
                table.c.terminal.is_(False),table.c.attempt_id!=own_attempt_id if own_attempt_id is not None else sa.true()).limit(1)).first():return None
    if db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
            g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return None
    return digest


def successor_reservation_values(db,buy,*,scope,proof,attempt_id,outcomes,events):
    """One successor can consume a completed lifecycle, under account writer."""
    from .tqqq_native_buy import TQQQCompletedCycleWitness
    w=proof.completed_cycle
    if (type(w) is not TQQQCompletedCycleWitness or w.scope!=scope or w.cycle==proof.identity.lifecycle_id
        or proof.holding or proof.orderable or proof.core_before_micros or proof.reserve_before_micros):return None
    digest=verified_completed_cycle(db,buy,scope=scope,cycle=w.cycle,exit_day=w.exit_day,
        cash_snapshot_id=proof.cash_snapshot_id,custody_snapshot_id=proof.custody_snapshot_id,outcomes=outcomes,events=events)
    if digest is None or digest!=w.close_digest:return None
    key=dict(market="US",account=proof.identity.account_id,epoch=scope.epoch)
    t=buy.tqqq_cycle_successor;g=buy.g;a=g.actions
    if db.execute(sa.select(t.c.attempt_id).where(g._where(t,key),
            sa.or_(t.c.previous_cycle==w.cycle,t.c.next_cycle==proof.identity.lifecycle_id))).first():return None
    # No foreign trading epoch or other unclosed historical lifecycle can be
    # bypassed by pointing to a convenient closed cycle. The previous current
    # cycle must be the only unconsumed predecessor.
    other=db.execute(sa.select(a.c.action_key).select_from(a.outerjoin(t,sa.and_(
        t.c.market==a.c.market,t.c.account==a.c.account_id,t.c.epoch==a.c.trading_epoch_id,t.c.previous_cycle==a.c.lifecycle_id))).where(
        a.c.env=="practice",a.c.market=="US",a.c.account_id==proof.identity.account_id,a.c.strategy_owner=="TQQQ_INFINITE",
        a.c.lifecycle_id!=w.cycle,sa.or_(a.c.trading_epoch_id!=scope.epoch,t.c.attempt_id.is_(None))).limit(1)).first()
    if other:return None
    return dict(**key,previous_cycle=w.cycle,next_cycle=proof.identity.lifecycle_id,attempt_id=attempt_id,close_digest=digest)


def linked_successor_history(db,buy,*,scope,identity,attempt_id,data,outcomes,events):
    """Verify the exact consumed predecessor and original terminal evidence."""
    from datetime import date
    try:
        w=data["completed_cycle"]
        if (not isinstance(w,dict) or w["scope"]!={"market":scope.market,"account":scope.account,"trading_date":scope.trading_date.isoformat(),"epoch":scope.epoch}
            or w["cycle"]==identity.lifecycle_id or data["holding"]!=0 or data["orderable"]!=0
            or data["core_before_micros"]!=0 or data["reserve_before_micros"]!=0):return False
        key=dict(market="US",account=identity.account_id,epoch=scope.epoch,previous_cycle=w["cycle"])
        t=buy.tqqq_cycle_successor
        row=db.execute(sa.select(t).where(buy.g._where(t,key))).mappings().one_or_none()
        if (row is None or row["next_cycle"]!=identity.lifecycle_id or row["attempt_id"]!=attempt_id
            or row["close_digest"]!=w["close_digest"]):return False
        digest=verified_close_history(db,buy,scope=scope,cycle=w["cycle"],exit_day=date.fromisoformat(w["exit_day"]),outcomes=outcomes,events=events)
        return digest is not None and digest==w["close_digest"]
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False


def linked_successor_current(db,buy,*,scope,identity,attempt_id,data,outcomes,events):
    """Recheck the exact consumed close and fresh zero custody before send."""
    from datetime import date
    if not linked_successor_history(db,buy,scope=scope,identity=identity,attempt_id=attempt_id,data=data,outcomes=outcomes,events=events):return False
    # The account writer is already held. Do not repeat the original receipt
    # reads merely to check cash and custody immediately before I/O.
    key=dict(market="US",account=identity.account_id);g=buy.g
    cash=g._locked(db,buy.cash,key,"spendable_micros");custody=g._locked(db,g.custody,{**key,"symbol":"TQQQ"},"holding")
    if (cash is None or cash["epoch"]!=scope.epoch or cash["uncertain"] or cash["snapshot_id"]!=data["cash_snapshot_id"]
        or custody is None or custody["uncertain"] or custody["holding"]!=0 or custody["orderable"]!=0
        or custody["snapshot_id"]!=data["custody_snapshot_id"]):return False
    physical={**key,"symbol":"TQQQ"}
    for table in (g.reservations,buy.reserved):
        if db.execute(sa.select(table.c.attempt_id).where(g._where(table,physical),table.c.terminal.is_(False),
            table.c.attempt_id!=attempt_id).limit(1)).first():return False
    return db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
        g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first() is None
