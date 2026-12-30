"""Protection-only TQQQ advisory completion; never a native order outcome."""
from datetime import timedelta
from hashlib import sha256
import sqlalchemy as sa

from trader.us.infinite.models import Action,Status
from .decision_payload import encode
from .decision_events import Lane
from .tqqq_exit_ledger import first_exit


class _NoOrderFenceChanged(Exception):
    pass


def complete_protection_only_hold(runtime,claim,*,native,state,position,prior,decision,
                                  custody_snapshot_id,max_quote_age,writer_term,retry):
    """Retire just the evaluated native quote after exact no-SELL evidence.

    Normal dedicated BUY evaluation still owns the same lane during its
    original window. Uncertain/partial/prior-order cases stay CLAIMED. This
    records no decision outcome, order, reservation or economic mutation.
    """
    event=claim.item.event
    reason={
        (Action.WAIT,"price_above_buy_premium"):"US_TQQQ_PROTECTION_PRICE_WAIT",
        (Action.BLOCK,"tqqq_effective_regime_entry_block"):"US_TQQQ_PROTECTION_ENTRY_BLOCK",
    }.get((decision.native_action,decision.native_reason))
    if (reason is None or decision.native_qty!=0 or decision.advisory_sell_qty!=0
            or claim.lane is not Lane.INFINITE_PROTECTION or event.symbol!="TQQQ"
            or event.source_id!="US_WS_COLLECTOR" or retry is not None
            or native["state"].status is not Status.ACTIVE or state.status is not Status.ACTIVE
            or native["pending_buy"] is not False or native["pending_sell"] is not False
            or native["config"].allow_sell is not True or position.qty<=0
            or position.qty!=position.orderable_qty or position.average_price<=0
            or prior.status not in ("TQQQ_FIRST_EXIT_ABSENT","TQQQ_FIRST_EXIT_VERIFIED")
            or prior.status=="TQQQ_FIRST_EXIT_VERIFIED" and prior.residual!=position.qty):
        return False
    # A verified earlier TP1 is not proof that a newer order is absent.
    # The native adapter normalizes the stage for evaluation; keep original
    # caller recovery markers as independent no-order fences.
    original_metadata=native["state"].metadata
    if (not isinstance(original_metadata,dict)
            or original_metadata.get("pending_profit_stage")
            or str(original_metadata.get("profit_stage") or "NONE").upper()
               not in ("NONE","TP1_FILLED","TP1_DEFENSE_FILLED","TP1_REBOUND_FILLED")
            or (prior.status=="TQQQ_FIRST_EXIT_ABSENT"
                and str(state.metadata.get("profit_stage") or "NONE").upper()!="NONE")):
        return False

    def current():
        now=runtime._protection_gate.clock()
        return (runtime._valid_claim(claim)
                and not runtime._gate.allows_buy(claim.scope,infinite=True)
                and runtime._native_quote_fence.current(event)
                and timedelta(0)<=now-event.source_at<=max_quote_age
                and timedelta(0)<=now-event.observed_at<=max_quote_age)

    if not current():return False
    inbox=runtime._inbox;g=runtime._gateway
    key=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
    account=dict(market="US",account=sha256(claim.scope.account.encode()).hexdigest())
    custody_key={**account,"symbol":"TQQQ"}
    try:
        with inbox.engine.begin() as db:
            # Match the reservation lock order: lane, account writer, custody.
            owner=inbox._lock(db,key)
            if owner is None or owner["term"]!=claim.term:return False
            writer=g._locked(db,g.writer,account,"term")
            if writer is None or writer["epoch"]!=claim.scope.epoch or writer["term"]!=writer_term:return False
            holding=g._locked(db,g.custody,custody_key,"revision")
            if (holding is None or holding["uncertain"] is not False
                    or holding["snapshot_id"]!=custody_snapshot_id
                    or (holding["holding"],holding["orderable"])!=(position.qty,position.orderable_qty)):
                return False
            binding=g.binding
            owners=db.execute(sa.select(binding.c.owner,binding.c.lifecycle).where(
                g._where(binding,{**custody_key,"epoch":claim.scope.epoch}))).all()
            if owners!=[("TQQQ_INFINITE",state.cycle_id)]:return False
            for reservations in (g.reservations,runtime._cash_gate.reserved):
                if db.execute(sa.select(reservations.c.attempt_id).where(
                        g._where(reservations,custody_key),reservations.c.terminal.is_(False)).limit(1)).first():
                    return False
            # A damaged/recovering claim can outlive its reservation. Do not
            # infer no pending broker state merely from empty reservation rows.
            a=g.actions
            if db.execute(sa.select(a.c.action_key).where(
                    a.c.env=="practice",a.c.market=="US",a.c.account_id==account["account"],
                    a.c.strategy_owner=="TQQQ_INFINITE",sa.or_(a.c.active_attempt_id.is_not(None),
                    a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():
                return False
            if first_exit(db,g,scope=claim.scope,cycle=state.cycle_id,
                          outcomes=runtime._sell.outcomes,events=inbox.events)!=prior:return False
            e=inbox.events
            if not current():return False
            result=db.execute(e.update().where(e.c.lane_key==key,e.c.identity==claim.identity,
                e.c.symbol=="TQQQ",e.c.token==claim.token,e.c.term==claim.term,
                e.c.state=="CLAIMED",e.c.digest==digest,e.c.payload==payload).values(
                state="NO_ORDER",no_order_reason=reason,token=None,term=None))
            if not current():raise _NoOrderFenceChanged()
            return result.rowcount==1
    except (_NoOrderFenceChanged,sa.exc.SQLAlchemyError):
        return False
