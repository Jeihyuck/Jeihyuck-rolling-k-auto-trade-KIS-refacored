"""Retire an expired, unlinked US PB1 price claim, not a protection decision."""
from collections.abc import Mapping
from datetime import timedelta
from hashlib import sha256

import sqlalchemy as sa

from .decision_events import Lane,ClockSource,EventKind
from .decision_payload import encode
from .holding_ownership import HoldingProof

REASON="US_PB1_QUOTE_EXPIRED_NOT_EVALUATED"


class _QuoteFenceChanged(Exception):
    pass


def retire_expired_pb1_quote(runtime,claim,*,holdings,position,evidence,max_quote_age,native_price_field,writer_term):
    """Only the exact expired native quote, with independently fenced economics.

    No stop/runner evaluation is inferred. No risk counters, orders, fills,
    cash, custody or semantic action states are released. The next exact
    fresh quote must still pass the existing native strategy/order gate.
    """
    event=claim.item.event
    if (claim.lane is not Lane.PB1_PROTECTION or event.symbol=="TQQQ"
            or event.kind is not EventKind.QUOTE or event.source_id!="US_WS_COLLECTOR"
            or event.clock_source not in (ClockSource.NATIVE_EXCHANGE,ClockSource.LOCAL_RECEIPT_PROXY)
            or (event.clock_source is ClockSource.LOCAL_RECEIPT_PROXY and event.source_at!=event.observed_at)
            or writer_term!=runtime._writer_term or not isinstance(max_quote_age,timedelta)
            or max_quote_age<=timedelta(0) or native_price_field not in ("bid","last")):
        return False

    def expired_current():
        now=runtime._protection_gate.clock()
        return (runtime._valid_claim(claim) and runtime._native_quote_fence.current(event)
                and event.source_at<=event.observed_at<=now
                and (now-event.source_at>max_quote_age or now-event.observed_at>max_quote_age))

    # Never touch the DB for a still-fresh quote.
    if not expired_current():return False
    if (not isinstance(holdings,HoldingProof) or holdings.account_proven is not True
            or holdings.scope!=claim.scope or not isinstance(position,Mapping)
            or not isinstance(evidence,Mapping)):return False
    candidates=[p for p in holdings.proven if p.symbol==event.symbol and p.owner=="US_STANDARD"]
    if len(candidates)!=1 or any(s in ("*",event.symbol) for s,_ in holdings.blocked):return False
    p=candidates[0]
    life=position.get("position_lifecycle_id");portfolio=position.get("portfolio_epoch_id")
    def matching_inputs():
        return (p.quantity>0 and p.orderable==p.quantity
                and position.get("symbol")==event.symbol and position.get("strategy_owner")=="US_STANDARD"
                and position.get("position_cycle_id")==p.cycle_id
                and position.get("trading_epoch_id")==claim.scope.epoch
                and type(position.get("qty")) is int and position["qty"]==p.quantity
                and type(position.get("orderable_qty")) is int and position["orderable_qty"]==p.orderable
                and bool(life) and bool(portfolio)
                and position.get("position_lifecycle_id")==life and position.get("portfolio_epoch_id")==portfolio
                and evidence.get("scope")==claim.scope and evidence.get("symbol")==event.symbol
                and evidence.get("position_cycle_id")==p.cycle_id
                and evidence.get("position_lifecycle_id")==life
                and evidence.get("portfolio_epoch_id")==portfolio
                and evidence.get("verified_original_snapshot") is True
                and evidence.get("verified_quote_owner") is True
                and evidence.get("native_price_field")==native_price_field)
    if not matching_inputs():return False
    inbox=runtime._inbox;g=runtime._gateway
    key=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
    account=dict(market="US",account=sha256(claim.scope.account.encode()).hexdigest())
    physical={**account,"symbol":event.symbol}
    try:
        with inbox.engine.begin() as db:
            # Same lock order as actual reservation handoff. No economics
            # can be concurrently linked through an old token after expiry.
            owner=inbox._lock(db,key)
            if owner is None or owner["term"]!=claim.term:return False
            writer=g._locked(db,g.writer,account,"term")
            if writer is None or writer["epoch"]!=claim.scope.epoch or writer["term"]!=writer_term:return False
            custody=g._locked(db,g.custody,physical,"revision")
            if (custody is None or custody["uncertain"] is not False
                    or (custody["holding"],custody["orderable"])!=(p.quantity,p.orderable)):return False
            b=g.binding
            owners=db.execute(sa.select(b.c.owner,b.c.lifecycle).where(
                g._where(b,{**physical,"epoch":claim.scope.epoch}))).all()
            if owners!=[("US_STANDARD",p.cycle_id)]:return False
            for outcomes in (runtime._sell.outcomes,runtime._buy.outcomes):
                if db.execute(sa.select(outcomes.c.identity).where(outcomes.c.identity==claim.identity)).first():return False
            for reservations in (g.reservations,runtime._cash_gate.reserved):
                if db.execute(sa.select(reservations.c.attempt_id).where(g._where(reservations,physical),
                        reservations.c.terminal.is_(False)).limit(1)).first():return False
            if db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
                    g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return False
            a=g.actions
            if db.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="US",
                    a.c.account_id==account["account"],a.c.strategy_owner=="US_STANDARD",
                    a.c.lifecycle_id==p.cycle_id,sa.or_(a.c.active_attempt_id.is_not(None),
                    a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():return False
            if not (matching_inputs() and expired_current()):return False
            e=inbox.events
            result=db.execute(e.update().where(e.c.lane_key==key,e.c.identity==claim.identity,
                e.c.symbol==event.symbol,e.c.token==claim.token,e.c.term==claim.term,e.c.state=="CLAIMED",
                e.c.digest==digest,e.c.payload==payload).values(state="QUOTE_EXPIRED",
                no_order_reason=REASON,token=None,term=None))
            if not (matching_inputs() and expired_current()):raise _QuoteFenceChanged()
            return result.rowcount==1
    except (_QuoteFenceChanged,sa.exc.SQLAlchemyError):return False
