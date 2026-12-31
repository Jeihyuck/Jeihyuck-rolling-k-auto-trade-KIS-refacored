"""Exact isolated US PB1 old physical generation advisory retirement.

Only a currently owned, fresh native successor and a previously registered
different generation can retire an exact advisory. No order, cash, custody,
claim, stage or economic proof is changed. Uncertain/linked/history-bearing
symbols remain fenced. No waiting or gathering on the normal quote path.
"""
from datetime import datetime,timedelta
from hashlib import sha256
from time import monotonic
from types import SimpleNamespace
import sqlalchemy as sa

from .decision_events import ClockSource,EventKind,Lane
from .decision_payload import encode,event_identity
from .durable_decision_inbox import DurableDecisionClaim
from .balance_custody_evidence import account_balance_current,account_source_digest
from .recovery_sources import CustodyRow,balance_rows_digest
from trader.settlement.schema import applications,evidence

REASON="US_PB1_NATIVE_GENERATION_RETIRED_NOT_EVALUATED"
MAX_READY=4
CRITICAL_BUDGET=.100


class _RetirementUnproven(Exception):
    pass


def _require(value):
    if not value:raise _RetirementUnproven()


def _fresh_successor(bridge,symbol):
    """Current local native source snapshot, not global atomicity."""
    rt=bridge._runtime;s=bridge._supervisor
    if symbol not in rt._workset.pb1_holdings or symbol=="TQQQ":return None
    started=monotonic()
    now=rt._protection_gate.clock()
    if not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None:return None
    if not rt._protection_gate.window.allows(rt._scope,Lane.PB1_PROTECTION,now):return None
    quote=s.gate.read(rt._scope,symbol,now=now,max_source_age=timedelta(seconds=5),
        max_observed_age=timedelta(seconds=5),require_two_sided=True)
    if quote is None:return None
    event=quote.event
    if (event.scope!=rt._scope or event.symbol!=symbol or event.kind is not EventKind.QUOTE
            or event.source_id!="US_WS_COLLECTOR" or event.generation!=s.owner.generation
            or event.clock_source is not ClockSource.NATIVE_EXCHANGE or not quote.has_two_sided_quote
            or not bridge._current(event) or not rt._native_quote_fence.current(event)):
        return None
    effective=now+timedelta(seconds=max(0.,monotonic()-started))
    if (not rt._protection_gate.window.allows(rt._scope,Lane.PB1_PROTECTION,effective)
            or not event.source_at<=event.observed_at<=effective
            or effective-event.source_at>timedelta(seconds=5)
            or effective-event.observed_at>timedelta(seconds=5)):
        return None
    return quote,effective


def _old_fenced(bridge,event,successor):
    s=bridge._supervisor
    if event.generation!=s.owner.generation:
        return not bridge._current(event) and event.generation!=successor.event.generation
    # Same-physical-session subscription re-ACK can establish a new exact
    # sequence floor. A mere false current() without that proof is unknown.
    gate=s.gate;scope=s.owner.scope
    with gate._lock:
        floor=gate._sequence_floor.get(scope,{}).get(event.symbol)
        return (gate._active.get(scope)==s.owner and event.symbol in gate._acks.get(scope,{})
            and event.symbol not in gate._awaiting_trade.get(scope,set())
            and type(floor) is int and event.sequence<floor<=successor.event.sequence
            and not gate.is_event_current(s.owner,event)
            and gate.is_event_current(s.owner,successor.event))


def _locked_owner(db,bridge):
    s=bridge._supervisor;reg=s.registry;scope=s.owner.scope
    token=reg.token(s.owner);key=reg.key(scope);cred=s.credential_fingerprint
    # Same credential -> owner ordering as native registry acquire/retire.
    credential=db.execute(sa.select(reg.credentials.c.token).where(
        reg.credentials.c.fingerprint==cred).with_for_update(read=True,nowait=True)).scalar_one_or_none()
    row=db.execute(sa.select(reg.owners).where(reg.owners.c.key==key).with_for_update(read=True,nowait=True)).mappings().one_or_none()
    return credential==token and row is not None and row["active"] is True and row["term"]==s.owner.term and row["token"]==token and row["credential_fingerprint"]==cred


def _custody_cycle(db,rt,symbol,account):
    g=rt._gateway;scope=rt._scope;physical={**account,"symbol":symbol}
    row=db.execute(sa.select(g.custody).where(g._where(g.custody,physical)).with_for_update(nowait=True)).mappings().one_or_none()
    binding=db.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(g._where(g.binding,{**physical,"epoch":scope.epoch}))).all()
    _require(row is not None and row["uncertain"] is False and row["holding"]>0
        and row["holding"]==row["orderable"] and len(binding)==1 and binding[0].owner=="US_STANDARD"
        and isinstance(binding[0].lifecycle,str) and bool(binding[0].lifecycle)
        and isinstance(row["snapshot_id"],str) and row["snapshot_id"].startswith("account-balance-"))
    life=binding[0].lifecycle
    proof=row["account_source_proof"]
    _require(isinstance(proof,dict) and all(type(proof.get(k)) is int for k in ("term","revision","holding","orderable"))
        and account_balance_current(row,scope,SimpleNamespace(strategy_owner="US_STANDARD",lifecycle_id=life),
                                    rt._writer_term,rt._protection_gate.clock))
    source=db.execute(sa.select(g.balance_poll_state).where(g._where(g.balance_poll_state,account))).mappings().one_or_none()
    _require(source is not None and source["failures"]==0 and source["next_ms"]==0 and source["active_token"] is None)
    roster=source["verified_roster"]
    _require(isinstance(roster,dict) and set(roster)=={"observed","rows_sha256","rows"} and isinstance(roster["rows"],list)
        and all(isinstance(x,list) and len(x)==3 and isinstance(x[0],str) and x[0]
            and type(x[1]) is int and type(x[2]) is int and 0<=x[2]<=x[1]<=2**31-1 for x in roster["rows"]))
    native=tuple(CustodyRow(*x) for x in roster["rows"])
    _require(len({x.symbol for x in native})==len(native) and balance_rows_digest(native)==roster["rows_sha256"]
        and roster["observed"]==proof["observed"] and roster["rows_sha256"]==proof["rows_sha256"]
        and source["verified_token"]==proof["source_token"] and source["verified_source_digest"]==proof["source_digest"]
        and account_source_digest(scope,rt._writer_term,proof["source_token"],proof["observed"],proof["rows_sha256"])==proof["source_digest"]
        and [(x.holding,x.orderable) for x in native if x.symbol==symbol]==[(row["holding"],row["orderable"])])
    return life,row


def _no_economic_link(db,rt,symbol,account,life,ids):
    """No history inference: this narrow lane requires no related economic rows."""
    g=rt._gateway;physical={**account,"symbol":symbol}
    # Even a terminal or orphan same-symbol economics row is outside this
    # fast retirement proof. Unknown history is not treated as pre-trade.
    physical_tables=(g.reservations,rt._cash_gate.reserved,g.ack_bindings,g.receipts,g.local_no_send)
    for t in (applications,evidence):
        if not sa.inspect(db).has_table(t.name):return False
    def exists(t,*conditions):
        return sa.exists(sa.select(sa.literal(1)).select_from(t).where(*conditions))
    checks=[exists(t,g._where(t,physical)) for t in physical_tables]
    checks += [exists(rt._sell.outcomes,rt._sell.outcomes.c.identity.in_(ids)),
               exists(rt._buy.outcomes,rt._buy.outcomes.c.identity.in_(ids)),
               exists(g.actions,g.actions.c.market=="US",g.actions.c.account_id==account["account"],g.actions.c.lifecycle_id==life)]
    for t in (applications,evidence):
        checks.append(exists(t,t.c.market=="US",t.c.account_scope==account["account"],t.c.position_cycle_id==life))
    # Physical ownerless journal/cancel proofs cannot be assigned by guessing.
    checks.append(exists(g.dispatch_journal,
        ~exists(g.attempts,g.attempts.c.attempt_id==g.dispatch_journal.c.attempt_id)))
    checks.append(exists(g.cancel_proofs,g._where(g.cancel_proofs,account),
        ~exists(g.attempts,g.attempts.c.attempt_id==g.cancel_proofs.c.attempt_id)))
    return not any(db.execute(sa.select(*checks)).one())


def retire_old_us_native(bridge,symbol,claim=None):
    """Return number of exact retired rows; zero means no proof/no writes."""
    rt=bridge._runtime;g=rt._gateway;inbox=rt._inbox;scope=rt._scope;s=bridge._supervisor
    if (scope.market!="US" or symbol=="TQQQ" or symbol not in rt._workset.pb1_holdings
            or s.registry.engine is not g.engine or inbox.engine is not g.engine
            or g.engine.dialect.name!="postgresql"):
        return 0
    if claim is not None and (not isinstance(claim,DurableDecisionClaim) or claim.scope!=scope
            or claim.lane is not Lane.PB1_PROTECTION or claim.item.event.symbol!=symbol):return 0
    started=monotonic()
    try:
        initial=_fresh_successor(bridge,symbol)
        _require(initial is not None)
        lane=inbox.key(scope,Lane.PB1_PROTECTION);e=inbox.events
        account=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
        with g.engine.begin() as db:
            db.execute(sa.select(sa.func.set_config("lock_timeout","10ms",True),
                                 sa.func.set_config("statement_timeout","50ms",True)))
            l=db.execute(sa.select(inbox.lanes).where(inbox.lanes.c.key==lane).with_for_update(nowait=True)).mappings().one_or_none()
            _require(l is not None and (claim is None or l["term"]==claim.term))
            writer=db.execute(sa.select(g.writer).where(g._where(g.writer,account)).with_for_update(nowait=True)).mappings().one_or_none()
            _require(writer is not None and writer["epoch"]==scope.epoch and writer["term"]==rt._writer_term)
            if claim is None:
                _require(db.execute(sa.select(e.c.id).where(e.c.lane_key==lane,e.c.symbol==symbol,
                    sa.or_(e.c.state=="CLAIMED",sa.and_(e.c.state=="PENDING",e.c.urgent_hard.is_(True)))).limit(1)).first() is None)
                raw=db.execute(sa.select(e).where(e.c.lane_key==lane,e.c.symbol==symbol,e.c.state=="PENDING").order_by(e.c.id).limit(MAX_READY).with_for_update(nowait=True)).mappings().all()
            else:
                payload,digest=encode(claim.item)
                raw=db.execute(sa.select(e).where(e.c.lane_key==lane,e.c.identity==claim.identity,
                    e.c.symbol==symbol,e.c.state=="CLAIMED",e.c.token==claim.token,e.c.term==claim.term,
                    e.c.payload==payload,e.c.digest==digest).with_for_update(nowait=True)).mappings().all()
                _require(len(raw)==1)
            rows=[];old_generations=set();old_events=[]
            for row in raw:
                item=inbox._verified_row(row,scope,Lane.PB1_PROTECTION);old=item.event
                if old.generation==s.owner.generation and bridge._current(old):
                    if claim is not None:return 0
                    break
                if claim is None and (row["urgent_hard"] is not False or row["us_protection_started"] is not False):
                    break
                _require(old.scope==scope and old.symbol==symbol and old.kind is EventKind.QUOTE
                    and old.source_id=="US_WS_COLLECTOR" and old.clock_source is ClockSource.NATIVE_EXCHANGE
                    and item.quote is not None and item.quote.has_two_sided_quote and _old_fenced(bridge,old,initial[0])
                    and row["no_order_reason"] is None and row["coverage_proof"] is None and row["coverage_digest"] is None
                    and event_identity(item)==row["identity"])
                rows.append(row);old_events.append(old)
                if old.generation!=s.owner.generation:old_generations.add(sha256(old.generation.encode()).hexdigest())
            if not rows:return 0
            _require(_locked_owner(db,bridge))
            reg=s.registry;history=set(db.execute(sa.select(reg.generations.c.generation_key).where(
                reg.generations.c.key==reg.key(scope),reg.generations.c.generation_key.in_(old_generations))).scalars())
            _require(history==old_generations)
            life,custody=_custody_cycle(db,rt,symbol,account)
            _require(_no_economic_link(db,rt,symbol,account,life,tuple(r["identity"] for r in rows)))
            current=_fresh_successor(bridge,symbol)
            _require(current is not None and all(_old_fenced(bridge,old,current[0]) for old in old_events)
                and monotonic()-started<=CRITICAL_BUDGET)
            predicates=[]
            for row in rows:
                exact=[e.c.id==row["id"],e.c.lane_key==lane,e.c.symbol==symbol,e.c.identity==row["identity"],
                    e.c.payload==row["payload"],e.c.digest==row["digest"],e.c.state==row["state"],
                    e.c.token==row["token"],e.c.term==row["term"],e.c.urgent_hard==row["urgent_hard"],
                    e.c.us_protection_started==row["us_protection_started"],e.c.coverage_proof.is_(None),
                    e.c.coverage_digest.is_(None),e.c.no_order_reason.is_(None)]
                predicates.append(sa.and_(*exact))
            result=db.execute(e.update().where(sa.or_(*predicates)).values(
                state="QUOTE_EXPIRED",no_order_reason=REASON,token=None,term=None))
            _require(result.rowcount==len(rows))
            final_started=monotonic()
            final=_fresh_successor(bridge,symbol)
            _require(final is not None and all(_old_fenced(bridge,old,final[0]) for old in old_events))
            # Include even local generation-lock wait in the last source age.
            # No arbitrary clock or external I/O after this conservative sample.
            at=final[1]+timedelta(seconds=max(0.,monotonic()-final_started))
            ev=final[0].event
            _require(ev.source_at<=ev.observed_at<=at and at-ev.source_at<=timedelta(seconds=5)
                and at-ev.observed_at<=timedelta(seconds=5) and rt._protection_gate.window.allows(scope,Lane.PB1_PROTECTION,at)
                and account_balance_current(custody,scope,SimpleNamespace(strategy_owner="US_STANDARD",lifecycle_id=life),
                rt._writer_term,lambda:at) and monotonic()-started<=CRITICAL_BUDGET)
            return len(rows)
    except (_RetirementUnproven,ValueError,TypeError,AttributeError,KeyError,ArithmeticError,sa.exc.SQLAlchemyError):
        return 0
