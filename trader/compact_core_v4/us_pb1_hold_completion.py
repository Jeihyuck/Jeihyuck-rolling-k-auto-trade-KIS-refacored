"""Atomically complete a native US PB1 no-order observation with durable stage truth."""
from datetime import timedelta
from hashlib import sha256

import sqlalchemy as sa

from .decision_payload import encode
from .us_runner_stage_ledger import read_runner_stages, runner_no_other_orders


class _HoldFenceChanged(Exception):
    pass


def complete_verified_hold(runtime,claim,*,holdings,position,runner_evidence,
                           max_quote_age,reason,custody_snapshot_id):
    """Only event state changes; no reservation, receipt or economics mutation."""
    if reason not in ("US_NATIVE_PROTECTION_HOLD","US_NATIVE_PROTECTION_ONE_SHARE"):
        return "US_PROTECTION_HOLD_UNPROVEN"
    event=claim.item.event
    def current():
        now=runtime._protection_gate.clock()
        return (runtime._valid_claim(claim) and runtime._native_quote_fence.current(event)
                and isinstance(max_quote_age,timedelta) and max_quote_age>timedelta(0)
                and event.source_at<=event.observed_at<=now
                and now-event.source_at<=max_quote_age and now-event.observed_at<=max_quote_age)

    if not current():return "US_PROTECTION_HOLD_UNPROVEN"
    owners=[p for p in holdings.proven if p.symbol==event.symbol and p.owner=="US_STANDARD"]
    if len(owners)!=1 or any(s in ("*",event.symbol) for s,_ in holdings.blocked):
        return "US_PROTECTION_HOLD_UNPROVEN"
    p=owners[0]
    inbox=runtime._inbox;g=runtime._gateway
    key=inbox.key(claim.scope,claim.lane);payload,digest=encode(claim.item)
    account=dict(market="US",account=sha256(claim.scope.account.encode()).hexdigest())
    physical={**account,"symbol":event.symbol}
    e=inbox.events
    try:
        with inbox.engine.begin() as db:
            # Identical lane -> writer -> custody lock order to reservation.
            owner=inbox._lock(db,key)
            if owner is None or owner["term"]!=claim.term:return "US_ADVISORY_CLAIM_STALE"
            exact=e.c.lane_key==key,e.c.identity==claim.identity,e.c.symbol==event.symbol,e.c.token==claim.token,e.c.term==claim.term,e.c.state=="CLAIMED",e.c.digest==digest,e.c.payload==payload
            if db.execute(sa.select(e.c.identity).where(*exact)).first() is None:
                return "US_ADVISORY_CLAIM_STALE"
            writer=g._locked(db,g.writer,account,"term")
            if writer is None or writer["epoch"]!=claim.scope.epoch or writer["term"]!=runtime._writer_term:
                return "US_PROTECTION_HOLD_UNPROVEN"
            stage=read_runner_stages(db,g,scope=claim.scope,symbol=event.symbol,cycle=p.cycle_id,
                native_lifecycle=position["position_lifecycle_id"],portfolio_epoch=position["portfolio_epoch_id"],
                contract_sha=runner_evidence["contract_sha"],outcomes=runtime._sell.outcomes,events=e)
            if (stage.partial,stage.final)!=(runner_evidence["partial_stage_status"],runner_evidence["final_stage_status"]):
                return "US_RUNNER_EVIDENCE_UNPROVEN"
            if stage.partial not in ("NOT_TRIGGERED","DONE") or stage.final!="NOT_TRIGGERED":
                return "US_RUNNER_EVIDENCE_UNPROVEN"
            # The completed-partial path needs independently current custody and
            # no live/uncertain order. Ordinary pre-partial HOLD retains its
            # original scope, with the new exact durable stage consistency check.
            if stage.partial=="DONE":
                custody=g._locked(db,g.custody,physical,"revision")
                if (custody is None or custody["uncertain"] is not False
                        or not isinstance(custody_snapshot_id,str) or not custody_snapshot_id
                        or custody["snapshot_id"]!=custody_snapshot_id
                        or (custody["holding"],custody["orderable"])!=(p.quantity,p.orderable)
                        or (p.quantity,p.orderable)!=(position["qty"],position["orderable_qty"])
                        or p.quantity<=0 or p.orderable!=p.quantity):
                    return "US_PROTECTION_HOLD_UNPROVEN"
                b=g.binding
                if db.execute(sa.select(b.c.owner,b.c.lifecycle).where(
                        g._where(b,{**physical,"epoch":claim.scope.epoch}))).all()!=[("US_STANDARD",p.cycle_id)]:
                    return "US_PROTECTION_HOLD_UNPROVEN"
                if not runner_no_other_orders(db,g,physical):
                    return "US_PROTECTION_HOLD_UNPROVEN"
                if db.execute(sa.select(g.receipts.c.digest).where(g._where(g.receipts,physical),
                        g.receipts.c.state.in_(("PENDING","CONFLICT"))).limit(1)).first():
                    return "US_PROTECTION_HOLD_UNPROVEN"
                a=g.actions
                if db.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="US",
                        a.c.account_id==account["account"],a.c.strategy_owner=="US_STANDARD",
                        a.c.lifecycle_id==p.cycle_id,sa.or_(a.c.active_attempt_id.is_not(None),
                        a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).limit(1)).first():
                    return "US_PROTECTION_HOLD_UNPROVEN"
                for table in (runtime._sell.outcomes,runtime._buy.outcomes):
                    if db.execute(sa.select(table.c.identity).where(table.c.identity==claim.identity)).first():
                        return "US_PROTECTION_HOLD_UNPROVEN"
            if not current():return "US_PROTECTION_HOLD_UNPROVEN"
            result=db.execute(e.update().where(*exact).values(state="NO_ORDER",no_order_reason=reason,token=None,term=None))
            if not current():raise _HoldFenceChanged()
            return "US_NATIVE_PROTECTION_HOLD_RECORDED" if result.rowcount==1 else "US_ADVISORY_CLAIM_STALE"
    except (_HoldFenceChanged,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return "US_PROTECTION_HOLD_UNPROVEN"
