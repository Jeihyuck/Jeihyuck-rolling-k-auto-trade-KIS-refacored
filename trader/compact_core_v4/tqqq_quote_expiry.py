"""Exact expired native TQQQ advisory; not a protection evaluation or order."""
from datetime import timedelta
from copy import deepcopy
from hashlib import sha256

import sqlalchemy as sa

from trader.us.infinite.models import Status
from .decision_events import Lane,ClockSource,EventKind
from .decision_payload import encode
from .tqqq_exit_ledger import first_exit


class _ExpiryFenceChanged(Exception):
    pass


def retire_expired_tqqq_protection_claim(runtime,claim,*,native,state,position,
        custody_snapshot_id,max_quote_age,writer_term):
    """Expire only an old unlinked quote outside the dedicated BUY window.

    Existing canonical max_quote_age defines expiry, including receipt-only
    proxy observations whose source and receipt clocks are exactly equal.
    This never claims an exchange timestamp for a proxy. At the boundary it is
    still eligible for native evaluation. A future/rolled-back clock is
    unknown, not expired. No decision, HOLD, order, receipt, claim, or
    economic outcome is inferred from the absence of a fresh quote.
    """
    event=claim.item.event
    metadata=deepcopy(state.metadata)
    if (claim.lane is not Lane.INFINITE_PROTECTION or event.symbol!="TQQQ"
            or event.kind is not EventKind.QUOTE or event.source_id!="US_WS_COLLECTOR"
            or event.clock_source not in (ClockSource.NATIVE_EXCHANGE,ClockSource.LOCAL_RECEIPT_PROXY)
            or (event.clock_source is ClockSource.LOCAL_RECEIPT_PROXY and event.source_at!=event.observed_at)
            or writer_term!=runtime._writer_term or not isinstance(max_quote_age,timedelta)
            or max_quote_age<=timedelta(0) or state.status is not Status.ACTIVE
            or not isinstance(metadata,dict) or metadata.get("pending_profit_stage")
            or str(metadata.get("profit_stage") or "NONE").upper()
                not in ("NONE","TP1_FILLED","TP1_DEFENSE_FILLED","TP1_REBOUND_FILLED")
            or native.get("pending_buy") is not False or native.get("pending_sell") is not False
            or native.get("authoritative_position") is not True
            or position.qty<=0 or position.orderable_qty!=position.qty):
        return False

    def current():
        now=runtime._protection_gate.clock()
        return (runtime._valid_claim(claim)
                and not runtime._gate.allows_buy(claim.scope,infinite=True)
                and runtime._native_quote_fence.current(event)
                and state.metadata==metadata and native.get("pending_buy") is False
                and native.get("pending_sell") is False and native.get("authoritative_position") is True
                and event.source_at<=event.observed_at<=now
                and (now-event.source_at>max_quote_age or now-event.observed_at>max_quote_age))

    if not current():return False
    inbox=runtime._inbox;g=runtime._gateway
    key=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
    account=dict(market="US",account=sha256(claim.scope.account.encode()).hexdigest())
    physical={**account,"symbol":"TQQQ"}
    try:
        with inbox.engine.begin() as db:
            # Same lock order as the canonical reservation: lane, writer,
            # custody. Only the exact current owner may discard stale advice.
            owner=inbox._lock(db,key)
            if owner is None or owner["term"]!=claim.term:return False
            writer=g._locked(db,g.writer,account,"term")
            if writer is None or writer["epoch"]!=claim.scope.epoch or writer["term"]!=writer_term:return False
            holding=g._locked(db,g.custody,physical,"revision")
            if (holding is None or holding["uncertain"] is not False
                    or holding["snapshot_id"]!=custody_snapshot_id
                    or (holding["holding"],holding["orderable"])!=(position.qty,position.orderable_qty)):
                return False
            binding=g.binding
            owners=db.execute(sa.select(binding.c.owner,binding.c.lifecycle).where(
                g._where(binding,{**physical,"epoch":claim.scope.epoch}))).all()
            if owners!=[("TQQQ_INFINITE",state.cycle_id)]:return False
            for outcomes in (runtime._sell.outcomes,runtime._buy.outcomes):
                if db.execute(sa.select(outcomes.c.identity).where(outcomes.c.identity==claim.identity)).first():
                    return False
            for reservations in (g.reservations,runtime._cash_gate.reserved):
                if db.execute(sa.select(reservations.c.attempt_id).where(
                        g._where(reservations,physical),reservations.c.terminal.is_(False)).limit(1)).first():
                    return False
            if db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
                    g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return False
            actions=g.actions
            if db.execute(sa.select(actions.c.action_key).where(
                    actions.c.env=="practice",actions.c.market=="US",actions.c.account_id==account["account"],
                    actions.c.strategy_owner=="TQQQ_INFINITE",sa.or_(actions.c.active_attempt_id.is_not(None),
                    actions.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():return False
            prior=first_exit(db,g,scope=claim.scope,cycle=state.cycle_id,
                              outcomes=runtime._sell.outcomes,events=inbox.events)
            if prior.status=="TQQQ_FIRST_EXIT_VERIFIED":
                if prior.residual!=position.qty or str(metadata.get("profit_stage") or "NONE").upper() not in (
                        "NONE",prior.stage+"_FILLED"):return False
            elif prior.status!="TQQQ_FIRST_EXIT_ABSENT" or str(metadata.get("profit_stage") or "NONE").upper()!="NONE":
                return False
            e=inbox.events
            if not current():return False
            result=db.execute(e.update().where(e.c.lane_key==key,e.c.identity==claim.identity,
                e.c.symbol=="TQQQ",e.c.token==claim.token,e.c.term==claim.term,e.c.state=="CLAIMED",
                e.c.digest==digest,e.c.payload==payload).values(state="QUOTE_EXPIRED",
                no_order_reason="US_TQQQ_QUOTE_EXPIRED_NOT_EVALUATED",token=None,term=None))
            if not current():raise _ExpiryFenceChanged()
            return result.rowcount==1
    except (_ExpiryFenceChanged,sa.exc.SQLAlchemyError):return False
