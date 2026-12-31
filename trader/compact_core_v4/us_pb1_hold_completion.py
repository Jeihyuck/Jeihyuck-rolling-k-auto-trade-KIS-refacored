"""Atomically complete a native US PB1 no-order observation with durable stage truth."""
from datetime import timedelta
from hashlib import sha256
from types import SimpleNamespace

import sqlalchemy as sa

from .decision_payload import encode
from .us_runner_stage_ledger import read_runner_stages
from .balance_custody_evidence import account_balance_current,account_source_digest


def _hold_guard_statement(runtime):
    """Reuse immutable SQL shape only, never a prior row or data decision."""
    stmt=getattr(runtime,"_hold_current_custody_guard",None)
    if stmt is not None:return stmt
    g=runtime._gateway; inv,b=g.custody,g.binding
    sell,buy=g.reservations,runtime._cash_gate.reserved
    rec,a,poll=g.receipts,g.actions,g.balance_poll_state
    account={k:sa.bindparam("hold_"+k) for k in ("market","account")}
    physical={**account,"symbol":sa.bindparam("hold_symbol")}
    epoch,cycle,event_identity=(sa.bindparam("hold_"+x) for x in ("epoch","cycle","event_identity"))
    poll_scope=g._where(poll,account)
    binding_scope=g._where(b,{**physical,"epoch":epoch})
    stmt=sa.select(inv,
        sa.select(sa.func.count()).select_from(b).where(binding_scope).scalar_subquery().label("hold_owner_count"),
        sa.select(sa.func.count()).select_from(b).where(binding_scope,b.c.owner=="US_STANDARD",
            b.c.lifecycle==cycle).scalar_subquery().label("hold_exact_owner"),
        sa.exists(sa.select(sell.c.attempt_id).where(g._where(sell,physical),sell.c.terminal.is_(False))).label("hold_active_sell"),
        sa.exists(sa.select(buy.c.attempt_id).where(g._where(buy,physical),buy.c.terminal.is_(False))).label("hold_active_buy"),
        sa.exists(sa.select(rec.c.digest).where(g._where(rec,physical),rec.c.state.in_(("PENDING","CONFLICT")))).label("hold_pending"),
        sa.exists(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.market=="US",
            a.c.account_id==account["account"],a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==cycle,
            sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN"))))).label("hold_active_claim"),
        sa.exists(sa.select(runtime._sell.outcomes.c.identity).where(runtime._sell.outcomes.c.identity==event_identity)).label("hold_linked_sell"),
        sa.exists(sa.select(runtime._buy.outcomes.c.identity).where(runtime._buy.outcomes.c.identity==event_identity)).label("hold_linked_buy"),
        sa.exists(sa.select(poll.c.account).where(poll_scope)).label("hold_poll_seen"),
        sa.exists(sa.select(poll.c.account).where(poll_scope,
            poll.c.verified_token==inv.c.account_source_proof["source_token"].as_string(),
            poll.c.verified_source_digest==inv.c.account_source_proof["source_digest"].as_string(),
            poll.c.failures==0,poll.c.active_token.is_(None))).label("hold_poll_current")
    ).where(g._where(inv,physical)).with_for_update(of=inv)
    runtime._hold_current_custody_guard=stmt
    return stmt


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
            # Price and caller HoldingProof are not proof of current custody.
            # Writer lock already serializes all economic writers. Lock and
            # read the exact inventory and independent scoped debt predicates
            # in one statement rather than a second wide account-query loop.
            guard=db.execute(_hold_guard_statement(runtime),dict(
                hold_market="US",hold_account=account["account"],hold_symbol=event.symbol,
                hold_epoch=claim.scope.epoch,hold_cycle=p.cycle_id,hold_event_identity=claim.identity
            )).mappings().one_or_none()
            if (guard is None or guard["uncertain"] is not False
                    or not isinstance(custody_snapshot_id,str) or not custody_snapshot_id
                    or guard["snapshot_id"]!=custody_snapshot_id
                    or (guard["holding"],guard["orderable"])!=(p.quantity,p.orderable)
                    or (p.quantity,p.orderable)!=(position["qty"],position["orderable_qty"])
                    or p.quantity<=0 or p.orderable!=p.quantity
                    or guard["hold_owner_count"]!=1 or guard["hold_exact_owner"]!=1
                    or any(guard[k] for k in ("hold_active_sell","hold_active_buy","hold_pending",
                                            "hold_active_claim","hold_linked_sell","hold_linked_buy"))):
                return "US_PROTECTION_HOLD_UNPROVEN"
            custody=guard
            identity=SimpleNamespace(strategy_owner="US_STANDARD",lifecycle_id=p.cycle_id)
            clock=runtime._protection_gate.clock
            proof=custody["account_source_proof"]
            original_snapshot=custody_snapshot_id.startswith("account-balance-")
            token=proof.get("source_token") if isinstance(proof,dict) else None
            token_valid=(isinstance(token,str) and len(token)==32
                         and all(x in "0123456789abcdef" for x in token))
            if original_snapshot:
                if (not token_valid or not guard["hold_poll_current"]
                        or any(type(proof.get(k)) is not int for k in ("revision","holding","orderable","term"))
                        or not account_balance_current(custody,claim.scope,identity,runtime._writer_term,clock)):
                    return "US_PROTECTION_HOLD_UNPROVEN"
                # A token identifies a read, not an editable timestamp. The
                # durable poll digest binds original scope, time and rows; a
                # synthetically refreshed clock can never extend HOLD proof.
                if proof.get("source_digest")!=account_source_digest(claim.scope,runtime._writer_term,
                        token,proof["observed"],proof["rows_sha256"]):
                    return "US_PROTECTION_HOLD_UNPROVEN"
            if not original_snapshot and (proof is not None or guard["hold_poll_seen"] or runtime._native_quote_fence.applies(event)):
                # Generic isolated fixture tokens are not a broker account
                # chronology and cannot satisfy native WS HOLD proof.
                return "US_PROTECTION_HOLD_UNPROVEN"
            def current_proof():
                return current() and (not original_snapshot or account_balance_current(
                    custody,claim.scope,identity,runtime._writer_term,clock))
            if not current_proof():return "US_PROTECTION_HOLD_UNPROVEN"
            coverage=None
            if original_snapshot:
                from .us_prepared_protection import build_hold_coverage
                coverage=build_hold_coverage(runtime,claim,position,custody,runner_evidence,reason,clock())
            extra={} if coverage is None else dict(coverage_proof=coverage[0],coverage_digest=coverage[1])
            result=db.execute(e.update().where(*exact).values(state="NO_ORDER",no_order_reason=reason,token=None,term=None,**extra))
            if not current_proof():raise _HoldFenceChanged()
            return "US_NATIVE_PROTECTION_HOLD_RECORDED" if result.rowcount==1 else "US_ADVISORY_CLAIM_STALE"
    except (_HoldFenceChanged,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return "US_PROTECTION_HOLD_UNPROVEN"
