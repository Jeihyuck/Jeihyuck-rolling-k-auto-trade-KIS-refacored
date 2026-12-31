"""Experimental already-ready ordinary native US HOLD batch (isolated PG only).

This is not a scheduler, a batching timer, or a reservation path. Existing
hard/soft/runner native policy is evaluated per item. Only a bounded ready
batch with no prior runner action and exact current full balance can use
the faster atomic advisory completion. Every uncertainty leaves all ready
members CLAIMED for the existing independent path; no automatic retry.
"""
from datetime import timedelta
from hashlib import sha256
from time import monotonic
from types import SimpleNamespace
from collections.abc import Mapping
from copy import deepcopy
import sqlalchemy as sa

from .decision_events import Lane,ClockSource
from .decision_payload import encode
from .durable_decision_inbox import DurableDecisionClaim
from .balance_custody_evidence import account_balance_current,account_source_digest
from .us_runner_stage_ledger import ACTIONS,runner_stage_scope_valid
from .us_prepared_protection import build_hold_coverage

RETRY="US_READY_HOLD_BATCH_RETRY_INDEPENDENT"
RECORDED="US_NATIVE_PROTECTION_HOLD_RECORDED"
# No user-adjustable authority; prototype stays small and abandons slow
# batches rather than keeping the account writer for additional work.
MAX_READY=4
CRITICAL_BUDGET=0.100
_FIELDS={"holdings","position","evidence","risk_witness","runner_evidence",
         "max_quote_age","native_price_field","custody_snapshot_id"}


class _BatchUnproven(Exception):
    pass


def _require(ok):
    if not ok:raise _BatchUnproven()


def _ready_current(runtime,claim,args):
    event=claim.item.event
    now=runtime._protection_gate.clock();age=args["max_quote_age"]
    return (runtime._valid_claim(claim) and runtime._native_quote_fence.current(event)
            and isinstance(age,timedelta) and age>timedelta(0)
            and event.clock_source is ClockSource.NATIVE_EXCHANGE
            and event.source_id=="US_WS_COLLECTOR" and claim.item.quote.has_two_sided_quote
            and event.source_at<=event.observed_at<=now
            and now-event.source_at<=age and now-event.observed_at<=age)


def _guard_query(runtime,account,plans):
    g=runtime._gateway; inv,b=g.custody,g.binding
    sell,buy=g.reservations,runtime._cash_gate.reserved
    receipt,a,poll=g.receipts,g.actions,g.balance_poll_state
    symbols=tuple(x[0].item.event.symbol for x in plans)
    cycles=sa.case({x[0].item.event.symbol:x[2].cycle_id for x in plans},value=inv.c.symbol)
    eventid=sa.case({x[0].item.event.symbol:x[0].identity for x in plans},value=inv.c.symbol)
    def physical(t):
        return (t.c.market==inv.c.market,t.c.account==inv.c.account,t.c.symbol==inv.c.symbol)
    def exists(t,col,*pred):
        return sa.exists(sa.select(col).select_from(t).where(*pred).correlate(inv))
    bind=(*physical(b),b.c.epoch==runtime._scope.epoch)
    scoped_poll=(poll.c.market==inv.c.market,poll.c.account==inv.c.account)
    scoped_claim=(a.c.market=="US",a.c.account_id==inv.c.account,
                  a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==cycles)
    s,buyout=runtime._sell.outcomes,runtime._buy.outcomes
    return sa.select(inv,
        sa.select(sa.func.count()).select_from(b).where(*bind).correlate(inv).scalar_subquery().label("hold_owner_count"),
        sa.select(sa.func.count()).select_from(b).where(*bind,b.c.owner=="US_STANDARD",
            b.c.lifecycle==cycles).correlate(inv).scalar_subquery().label("hold_exact_owner"),
        exists(sell,sell.c.attempt_id,*physical(sell),sell.c.terminal.is_(False)).label("hold_active_sell"),
        exists(buy,buy.c.attempt_id,*physical(buy),buy.c.terminal.is_(False)).label("hold_active_buy"),
        exists(receipt,receipt.c.digest,*physical(receipt),receipt.c.state.in_(("PENDING","CONFLICT"))).label("hold_pending"),
        exists(a,a.c.action_key,*scoped_claim,a.c.env=="practice",
            sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state.in_(("IN_FLIGHT","UNCERTAIN")))).label("hold_active_claim"),
        # Exact read_runner_stages no-row fast path: includes older epochs,
        # uncertain or malformed economic links, any env, any prior action.
        exists(a,a.c.action_key,*scoped_claim,a.c.action.in_(ACTIONS)).label("hold_runner_history"),
        exists(s,s.c.identity,s.c.identity==eventid).label("hold_linked_sell"),
        exists(buyout,buyout.c.identity,buyout.c.identity==eventid).label("hold_linked_buy"),
        exists(poll,poll.c.account,*scoped_poll,poll.c.failures==0,poll.c.active_token.is_(None),
            poll.c.verified_token==inv.c.account_source_proof["source_token"].as_string(),
            poll.c.verified_source_digest==inv.c.account_source_proof["source_digest"].as_string()).label("hold_poll_current")
    ).where(g._where(inv,account),inv.c.symbol.in_(symbols)).order_by(inv.c.symbol).with_for_update(of=inv,nowait=True)


def _validate_row(runtime,claim,args,p,guard):
    position=args["position"];proof=guard["account_source_proof"];snap=args["custody_snapshot_id"]
    ident=SimpleNamespace(strategy_owner="US_STANDARD",lifecycle_id=p.cycle_id)
    _require(guard["uncertain"] is False and isinstance(snap,str) and snap.startswith("account-balance-")
        and guard["snapshot_id"]==snap and (guard["holding"],guard["orderable"])==(p.quantity,p.orderable)
        and (p.quantity,p.orderable)==(position["qty"],position["orderable_qty"])
        and p.quantity>0 and p.orderable==p.quantity
        and guard["hold_owner_count"]==1 and guard["hold_exact_owner"]==1
        and not any(guard[k] for k in ("hold_active_sell","hold_active_buy","hold_pending","hold_active_claim",
                                      "hold_runner_history","hold_linked_sell","hold_linked_buy")))
    token=proof.get("source_token") if isinstance(proof,dict) else None
    _require(isinstance(token,str) and len(token)==32 and all(x in "0123456789abcdef" for x in token)
        and guard["hold_poll_current"] and all(type(proof.get(k)) is int for k in ("revision","holding","orderable","term"))
        and account_balance_current(guard,claim.scope,ident,runtime._writer_term,runtime._protection_gate.clock)
        and proof.get("source_digest")==account_source_digest(claim.scope,runtime._writer_term,token,
                proof["observed"],proof["rows_sha256"]))
    return ident


def complete_ready_batch(runtime,ready):
    """Each element is (actual durable claim, exact native HOLD arguments).

    Returns per-input status. Any refusal preserves *all* held claims; caller
    may invoke the existing one-symbol path once after prioritizing SELLs.
    No retry loop, timer, automatic fallback, broker call or economics.
    """
    if not isinstance(ready,(tuple,list)) or not 2<=len(ready)<=MAX_READY:
        raise ValueError("bounded ready HOLD batch of 2..4 required")
    retry=(RETRY,)*len(ready)
    if runtime._inbox.engine.dialect.name!="postgresql":return retry
    try:
        plans=[];statuses=[];symbols=set();term=None
        for entry in ready:
            _require(isinstance(entry,(tuple,list)) and len(entry)==2)
            claim,args=entry
            _require(type(claim) is DurableDecisionClaim and isinstance(args,Mapping)
                and set(args)==_FIELDS and claim.scope==runtime._scope and claim.lane is Lane.PB1_PROTECTION
                and type(claim.term) is int and claim.term>0 and claim.item.event.symbol not in symbols)
            args=dict(args)
            # Freeze the caller's policy mapping once; subsequent validation
            # may not consume a mutable position/risk mapping from another item.
            for field in ("position","evidence","risk_witness","runner_evidence"):
                args[field]=deepcopy(args[field])
            if term is None:term=claim.term
            _require(claim.term==term)
            sym=claim.item.event.symbol;symbols.add(sym)
            p=[x for x in args["holdings"].proven if x.symbol==sym and x.owner=="US_STANDARD"]
            _require(len(p)==1 and not any(s in ("*",sym) for s,_ in args["holdings"].blocked)
                and _ready_current(runtime,claim,args))
            # Same original native rule implementation, not a caller HOLD flag.
            status,reason=runtime._evaluate_pb1_hold_reason(claim,**{k:v for k,v in args.items() if k!="custody_snapshot_id"},
                now=runtime._gate.clock())
            statuses.append(status if reason is None else RETRY)
            if reason is None:continue
            # Historical runner stage needs existing exact terminal proof, never
            # approximate it by NO_ORDER merely for speed.
            if not (runner_stage_scope_valid(claim.scope,sym,p[0].cycle_id,
                        args["position"]["position_lifecycle_id"],args["position"]["portfolio_epoch_id"],
                        args["runner_evidence"]["contract_sha"])
                    and args["runner_evidence"]["partial_stage_status"]=="NOT_TRIGGERED"
                    and args["runner_evidence"]["final_stage_status"]=="NOT_TRIGGERED"):
                continue
            plans.append((claim,args,p[0],reason,*encode(claim.item)))
        if len(plans)!=len(ready):return tuple(statuses)
        inbox=runtime._inbox;g=runtime._gateway;e=inbox.events
        scope=runtime._scope;key=inbox.key(scope,Lane.PB1_PROTECTION)
        account=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
        # Build bounded SQL shapes before any lane or account lock.
        guard_stmt=_guard_query(runtime,account,plans)
        exact=[sa.and_(e.c.identity==c.identity,e.c.symbol==c.item.event.symbol,
            e.c.lane_key==key,e.c.token==c.token,e.c.term==c.term,e.c.state=="CLAIMED",
            e.c.digest==digest,e.c.payload==payload,e.c.urgent_hard.is_(False))
            for c,args,p,reason,payload,digest in plans]
        urgent=sa.exists(sa.select(e.c.id).where(e.c.lane_key==key,
            e.c.urgent_hard.is_(True),e.c.state.in_(("PENDING","CLAIMED"))))
        def pre_current():
            return all(_ready_current(runtime,c,args) for c,args,p,reason,payload,digest in plans)
        def current(t0):
            return (monotonic()-t0<CRITICAL_BUDGET and pre_current() and monotonic()-t0<CRITICAL_BUDGET)
        with inbox.engine.begin() as db:
            # Transaction-local database protection only. NOWAIT cannot bound
            # table locks, query execution or transport itself. A network/driver
            # stall or commit remains outside an absolute wall-time guarantee.
            db.execute(sa.select(sa.func.set_config("lock_timeout","10ms",True),
                                 sa.func.set_config("statement_timeout","50ms",True)))
            # Do not hold the PB1 lane lock: the native urgent producer can
            # claim/requeue even while this ordinary candidate checks sources.
            # This nonblocking shared term guard only fences lane takeover.
            # Economic authorization stays under the original account writer.
            if bool(db.execute(sa.select(urgent)).scalar_one()):return retry
            _require(inbox.us_pb1_term_guard(db,key,shared=True) and pre_current())
            lane=db.execute(sa.select(inbox.lanes.c.term).where(inbox.lanes.c.key==key)).scalar_one_or_none()
            _require(lane==term and pre_current())
            # Initial exact claims are observations (not locks or authority).
            ev=e.alias("batch_urgent")
            blocked=sa.exists(sa.select(ev.c.id).where(ev.c.lane_key==key,
                ev.c.urgent_hard.is_(True),ev.c.state.in_(("PENDING","CLAIMED"))))
            exact_stmt=sa.select(e.c.identity,blocked.label("urgent_pending")).where(sa.or_(*exact))
            def active_exact(rows):
                return (len(rows)==len(plans) and not any(x.urgent_pending for x in rows)
                    and {x.identity for x in rows}=={x[0].identity for x in plans})
            _require(active_exact(db.execute(exact_stmt).all()) and pre_current())
            # Measure the actual writer-critical section; reads above held
            # neither the writer nor the PB1 lane/event row locks.
            t0=monotonic()
            writer=db.execute(sa.select(g.writer).where(g._where(g.writer,account)).with_for_update(nowait=True)).mappings().one_or_none()
            _require(writer is not None and writer["epoch"]==scope.epoch and writer["term"]==runtime._writer_term
                and current(t0))
            guards=db.execute(guard_stmt).mappings().all()
            _require(len(guards)==len(plans) and {x["symbol"] for x in guards}==symbols and current(t0))
            by_symbol={x["symbol"]:x for x in guards}
            proofs={};identities={}
            for c,args,p,why,payload,digest in plans:
                guard=by_symbol[c.item.event.symbol]
                ident=_validate_row(runtime,c,args,p,guard)
                proof=build_hold_coverage(runtime,c,args["position"],guard,args["runner_evidence"],why,
                    runtime._protection_gate.clock())
                _require(proof is not None)
                proofs[c.identity]=proof;identities[c.identity]=ident
            def final_current():
                return current(t0) and all(account_balance_current(by_symbol[c.item.event.symbol],c.scope,
                    identities[c.identity],runtime._writer_term,runtime._protection_gate.clock)
                    for c,args,p,why,payload,digest in plans) and current(t0)
            _require(final_current())
            # Late exact nonblocking row locks. If an urgent claim has
            # preempted/requeued any input or another urgent producer is
            # active, abort all ordinary completion. No wait for its lane.
            _require(active_exact(db.execute(exact_stmt.with_for_update(of=e,nowait=True)).all())
                and final_current())
            # One atomic event-only update; typed JSON binds avoid implicit
            # serializer/adaptor differences. Every predicate remains exact.
            reasons={c.identity:why for c,args,p,why,payload,digest in plans}
            bodies={i:sa.bindparam("holdbody"+str(j),value=v[0],type_=e.c.coverage_proof.type)
                    for j,(i,v) in enumerate(proofs.items())}
            digests={i:v[1] for i,v in proofs.items()}
            result=db.execute(e.update().where(sa.or_(*exact)).values(state="NO_ORDER",token=None,term=None,
                no_order_reason=sa.case(reasons,value=e.c.identity),
                coverage_proof=sa.case(bodies,value=e.c.identity),
                coverage_digest=sa.case(digests,value=e.c.identity)))
            _require(result.rowcount==len(plans) and final_current()
                and not bool(db.execute(sa.select(urgent)).scalar_one()) and final_current())
        return (RECORDED,)*len(plans)
    except (_BatchUnproven,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
        return retry
