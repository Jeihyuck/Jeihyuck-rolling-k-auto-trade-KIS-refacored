"""Classify only immutable native observation-stage minutes, not trade signals."""
from .decision_events import Lane
from .decision_inputs import BoundDecisionInput
from .completed_bars import MINUTE
from .kr_entry_advisory import native_rows
from trader.kr.opening_bar_contract import (
    clean_completed_bars, _completed_bar_structure, _native_window_structure,
)

_OBSERVATION_WAIT = frozenset((
    "OPENING_OBSERVATION", "POST_OPENING_CONFIRMATION_PENDING",
    "POST_OPENING_NATIVE_WINDOW_PENDING",
))


def native_opening_observation_reason(item):
    """An exact immutable completed minute cannot acquire later bars.

    Use the existing native policy's structural check at the actual minute
    completion, including its independent 5+3 fallback. UNKNOWN, stale, gaps
    or malformed data are not silently converted to observation-only. This
    only classifies an input; it does not evaluate or authorize a BUY.
    """
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.ENTRY
            or item.event.scope.market != "KR"
            or item.event.source_id != "KIS_FHKST03010200"
            or item.bar.start + MINUTE != item.event.source_at):
        return None
    try:
        rows=clean_completed_bars(native_rows(item),item.event.source_at)
        state,reason,_,after_open=_completed_bar_structure(rows,item.event.source_at)
        if state=="WAIT" and reason in _OBSERVATION_WAIT:
            return reason
        if state=="UNKNOWN" and reason=="OPENING_BARS_MISSING_OR_INCOMPLETE" and after_open:
            # This is the exact canonical fallback's structural prerequisite.
            fallback_state,fallback_reason=_native_window_structure(after_open,item.event.source_at)
            if fallback_state=="WAIT" and fallback_reason in _OBSERVATION_WAIT:
                return fallback_reason
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return None
    return None


def retire_exact_opening_wait(handoff,claim,*,reservation,decision,now):
    """An old native observation-only claim can finish, never release an order.

    Caller has already obtained a verified current native WS/volume witness
    and actual canonical WAIT verdict. No unverified/unknown event, economic
    reservation, receipt or uncertain action is retired.
    """
    from hashlib import sha256
    import sqlalchemy as sa
    from trader.execution_state import SemanticActionIdentity
    from .kr_session_gate import IsolatedKRSessionGate
    from .durable_decision_inbox import DurableDecisionClaim
    from .decision_payload import encode
    class Changed(Exception):pass
    if (not isinstance(claim,DurableDecisionClaim)
            or not isinstance(handoff._session,IsolatedKRSessionGate)
            or claim.lane is not Lane.ENTRY or decision.get("state")!="WAIT"
            or decision.get("not_order_authorization") is not True
            or decision.get("reason") not in _OBSERVATION_WAIT
            or native_opening_observation_reason(claim.item) is None):
        return False
    identity=reservation.get("identity");term=reservation.get("writer_term")
    account=sha256(claim.scope.account.encode()).hexdigest()
    symbol=claim.item.event.symbol
    if (not isinstance(identity,SemanticActionIdentity) or identity.env!="practice"
            or identity.market!="KR" or identity.account_id!=account
            or identity.trading_epoch_id!=claim.scope.epoch or identity.trade_date!=claim.scope.trading_date
            or identity.strategy_owner!="PB1" or identity.action!="BUY_ENTRY:ENTRY"
            or identity.action_instance is not None or type(term) is not int
            or reservation.get("verified_fresh_cash") is not True
            or reservation.get("verified_entry_authorized") is not True
            or not isinstance(reservation.get("attempt_id"),str) or not reservation["attempt_id"]):
        return False
    def current():
        actual=handoff._session.clock()
        return (handoff._session.allows_item(claim.item)
                and actual>=now>=claim.item.event.observed_at
                and native_opening_observation_reason(claim.item) is not None)
    if not current():return False
    inbox=handoff.inbox;cash=handoff.cash_gate;g=cash.g
    k=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
    scope_key=dict(market="KR",account=account);physical={**scope_key,"symbol":symbol}
    try:
        with inbox.engine.begin() as db:
            owner=inbox._lock(db,k)
            if owner is None or owner["term"]!=claim.term:return False
            writer=g._locked(db,g.writer,scope_key,"term")
            if writer is None or writer["epoch"]!=claim.scope.epoch or writer["term"]!=term:return False
            custody=g._locked(db,g.custody,physical,"revision")
            if (custody is None or custody["snapshot_id"]!=reservation.get("custody_snapshot_id")
                    or custody["uncertain"] is not False or custody["holding"]!=0 or custody["orderable"]!=0):return False
            bindings=db.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(
                g._where(g.binding,{**physical,"epoch":claim.scope.epoch}))).all()
            if bindings!=[("PB1",identity.lifecycle_id)]:return False
            if db.execute(sa.select(handoff.outcomes.c.identity).where(sa.or_(
                    handoff.outcomes.c.identity==claim.identity,
                    handoff.outcomes.c.attempt_id==reservation["attempt_id"]))).first():return False
            for table in (g.reservations,cash.reserved):
                if db.execute(sa.select(table.c.attempt_id).where(sa.or_(
                        table.c.attempt_id==reservation["attempt_id"],
                        sa.and_(g._where(table,physical),table.c.terminal.is_(False)))).limit(1)).first():return False
            if db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
                    g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():return False
            a=g.actions
            if db.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="KR",
                    a.c.account_id==account,a.c.strategy_owner=="PB1",a.c.lifecycle_id==identity.lifecycle_id,
                    sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():return False
            if not current():return False
            e=inbox.events
            result=db.execute(e.update().where(e.c.lane_key==k,e.c.identity==claim.identity,
                e.c.symbol==symbol,e.c.token==claim.token,e.c.term==claim.term,e.c.state=="CLAIMED",
                e.c.digest==digest,e.c.payload==payload).values(state="NO_ORDER",token=None,term=None,
                no_order_reason="KR_NATIVE_OPENING_OBSERVATION_RETIRED"))
            if not current():raise Changed()
            return result.rowcount==1
    except (Changed,sa.exc.SQLAlchemyError):return False
