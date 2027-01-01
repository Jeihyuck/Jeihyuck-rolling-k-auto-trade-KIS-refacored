"""Retire an expired *advisory*, never an order or a possible send.

Only the native US one-minute event, existing strategy age cutoff and the
actual current session clock qualify. The lane and account writer locks
serialize against the existing atomic BUY reservation/outcome/DONE handoff.
An unlinked CLAIMED row alone is not proof of a missing send.
"""
from datetime import datetime, timedelta
from hashlib import sha256
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .completed_bars import MINUTE
from .decision_events import ClockSource, Lane
from .decision_inputs import BoundDecisionInput
from .decision_payload import encode, event_identity, _dump
from .durable_decision_inbox import DurableDecisionClaim
from .us_session_gate import IsolatedUSSessionGate

EXPIRED = "US_ENTRY_MINUTE_EXPIRED_NO_ORDER"
UNPROVEN = "US_ENTRY_MINUTE_EXPIRY_UNPROVEN"
REASON = "US_NATIVE_ENTRY_MINUTE_EXPIRED"


def native_entry_expired(item, now):
    # Same strict >180 seconds from the bar START as the existing native
    # evaluate_price_opportunity recent_minute_bars_stale rule. Do not use
    # arrival/processing time or a new strategy threshold.
    if (not isinstance(item, BoundDecisionInput) or item.lane is not Lane.ENTRY
            or item.event.scope.market != "US" or item.event.symbol == "TQQQ"
            or item.event.source_id != "KIS_OVERSEAS_1M"
            or item.event.clock_source is not ClockSource.NATIVE_EXCHANGE
            or not isinstance(now, datetime) or now.tzinfo is None
            or now.utcoffset() is None or item.bar is None or item.window is None
            or item.bar.start + MINUTE != item.event.source_at
            or not item.window.recent_bars or item.window.recent_bars[-1] != item.bar):
        return False
    if not (item.event.source_at <= item.event.observed_at <= now
            and now - item.bar.start > timedelta(seconds=180)):
        return False
    # A malformed window is not a proven expired native frame. Keep its
    # existing conservative fence instead of manufacturing NO_ORDER.
    try:
        from .us_entry_advisory import native_us_rows
        if any(b.event.clock_source is not ClockSource.NATIVE_EXCHANGE
               or b.start+MINUTE!=b.event.source_at
               for b in (*item.window.opening_bars,*item.window.recent_bars)):
            return False
        native_us_rows(item, now)
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return False
    return True


def expiry_table(metadata):
    # Isolated schema only. Native payload remains unchanged in the inbox.
    # A separate immutable negative-evidence witness is not an order ACK.
    return sa.Table("cc_v4_iso_us_entry_expiry", metadata,
        sa.Column("identity", sa.String(64), primary_key=True),
        sa.Column("event_digest", sa.String(64), nullable=False),
        sa.Column("lane_key", sa.String(64), nullable=False),
        sa.Column("symbol", sa.String, nullable=False),
        sa.Column("source_at", sa.String, nullable=False),
        sa.Column("observed_at", sa.String, nullable=False),
        sa.Column("retired_at", sa.String, nullable=False),
        sa.Column("lane_term", sa.Integer, nullable=False),
        sa.Column("writer_term", sa.Integer, nullable=False),
        sa.Column("token_digest", sa.String(64), nullable=False),
        sa.Column("proof_digest", sa.String(64), nullable=False))


def _economic_conflicts(c, handoff, claim, account, reservation):
    cash=handoff.cash_gate
    g=cash.g
    a,b=g.actions,g.binding
    symbol=claim.item.event.symbol
    physical=dict(market="US",account=account,symbol=symbol)
    def exists(table,*where):
        return sa.exists(sa.select(sa.literal(1)).select_from(table).where(*where))
    # A current-day standard ENTRY, or an unresolved older one, with this
    # physical symbol or unknown binding, must remain fenced. Exact known
    # siblings' orders need not block this advisory; no economic row is changed.
    candidates=sa.select(a.c.action_key).select_from(a.outerjoin(b,sa.and_(
        b.c.market==a.c.market,b.c.account==a.c.account_id,b.c.epoch==a.c.trading_epoch_id,
        b.c.owner==a.c.strategy_owner,b.c.lifecycle==a.c.lifecycle_id))).where(
        a.c.env=="practice",a.c.market=="US",a.c.account_id==account,
        a.c.strategy_owner=="US_STANDARD",a.c.action=="ENTRY",
        sa.or_(b.c.symbol==symbol,b.c.symbol.is_(None)),
        sa.or_(a.c.trade_date==claim.scope.trading_date,a.c.trade_date.is_(None),
               a.c.active_attempt_id.is_not(None),a.c.action_state!="SATISFIED"))
    checks=[
        exists(handoff.outcomes,handoff.outcomes.c.identity==claim.identity),
        exists(handoff.expiries,handoff.expiries.c.identity==claim.identity),
        sa.exists(candidates),
        exists(cash.reserved,g._where(cash.reserved,physical),cash.reserved.c.terminal.is_(False)),
        exists(g.reservations,g._where(g.reservations,physical),g.reservations.c.terminal.is_(False)),
        exists(g.receipts,g._where(g.receipts,physical),g.receipts.c.state.in_(("PENDING","CONFLICT"))),
        exists(g.ack_bindings,g._where(g.ack_bindings,physical),g.ack_bindings.c.trade_date==claim.scope.trading_date),
        exists(g.custody,g._where(g.custody,physical),sa.or_(g.custody.c.uncertain.is_(True),g.custody.c.holding!=0,g.custody.c.orderable!=0)),
        # A current possible-send journal with no semantic action cannot be
        # attributed to an unrelated symbol or safely dismissed as absent.
        exists(g.dispatch_journal,g.dispatch_journal.c.status.in_(("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")),
               ~sa.exists(sa.select(a.c.action_key).where(a.c.action_key==g.dispatch_journal.c.action_key).correlate(g.dispatch_journal))),
    ]
    if reservation is not None:
        ident=reservation.get("identity");attempt=reservation.get("attempt_id");key=reservation.get("client_order_key")
        if (not isinstance(ident,SemanticActionIdentity) or ident.env!="practice"
                or ident.market!="US" or ident.account_id!=account
                or ident.trading_epoch_id!=claim.scope.epoch or ident.trade_date!=claim.scope.trading_date
                or ident.strategy_owner!="US_STANDARD" or ident.action!="ENTRY"
                or not isinstance(attempt,str) or not attempt or not isinstance(key,str) or not key):
            return True
        checks.extend((
            ~exists(b,g._where(b,{**physical,"epoch":claim.scope.epoch,
                                  "owner":"US_STANDARD","lifecycle":ident.lifecycle_id})),
            exists(a,a.c.action_key==ident.action_key),
            exists(g.attempts,sa.or_(g.attempts.c.attempt_id==attempt,
                                  g.attempts.c.action_key==ident.action_key,
                                  g.attempts.c.client_order_key==key)),
            exists(handoff.outcomes,sa.or_(handoff.outcomes.c.attempt_id==attempt,
                                         handoff.outcomes.c.action_key==ident.action_key,
                                         handoff.outcomes.c.client_key==key)),
            exists(cash.reserved,sa.or_(cash.reserved.c.attempt_id==attempt,
                                     cash.reserved.c.action_key==ident.action_key)),
            exists(g.reservations,sa.or_(g.reservations.c.attempt_id==attempt,
                                       g.reservations.c.action_key==ident.action_key)),
            exists(g.dispatch_journal,sa.or_(g.dispatch_journal.c.attempt_id==attempt,
                                          g.dispatch_journal.c.action_key==ident.action_key)),
            exists(g.ack_bindings,sa.or_(g.ack_bindings.c.attempt_id==attempt,
                                       g.ack_bindings.c.client_key==key)),
            exists(g.receipts,g.receipts.c.attempt_id==attempt),
            exists(g.local_no_send,g.local_no_send.c.attempt_id==attempt),
        ))
    return bool(c.execute(sa.select(sa.or_(*checks))).scalar_one())


def retire_expired_entry(handoff,scope,*,term,writer_term,claim=None,reservation=None):
    return _retire_unlinked_entry(handoff,scope,term=term,writer_term=writer_term,claim=claim,reservation=reservation)


def _retire_unlinked_entry(handoff,scope,*,term,writer_term,claim=None,reservation=None,_fresh=None):
    """Return None if not expired, or explicit terminal/unproven classification.

    The existing lane claim query supplies exact current active identity even
    for a same-term stall. A writer racing this retirement takes the same lane
    lock before any economic write. Never clear a linked DONE event, retry an
    old intent, or change an economic claim, reservation, ACK, journal, holding,
    or order state.
    """
    # Exact held #834 transaction shared by the detached diagnostic only.
    # Default expiry selector, guard, witness and return remain unchanged.
    if _fresh is not None:
        from .us_entry_immutable_wait import _FreshReversalWitness,WAIT_REASON,WAIT_RETIRED,WAIT_UNPROVEN
        if (type(_fresh) is not _FreshReversalWitness or _fresh.runtime._buy is not handoff
                or _fresh.claim!=claim or _fresh.reservation!=reservation):
            return None
    unproven=UNPROVEN if _fresh is None else WAIT_UNPROVEN
    reason=REASON if _fresh is None else WAIT_REASON
    success=EXPIRED if _fresh is None else WAIT_RETIRED
    def qualifies(item,at):
        return native_entry_expired(item,at) if _fresh is None else _fresh.current(item,at)
    gate=handoff._session
    if (not isinstance(gate,IsolatedUSSessionGate) or scope!=gate.window.scope
            or type(term) is not int or type(writer_term) is not int):
        return None
    inbox=handoff.inbox;g=handoff.cash_gate.g
    k=inbox.key(scope,Lane.ENTRY);e=inbox.events
    initial=gate.clock()
    if (not isinstance(claim,DurableDecisionClaim)
            or claim.scope!=scope or claim.lane is not Lane.ENTRY or claim.term!=term
            or not qualifies(claim.item,initial)):
        return None
    class Changed(RuntimeError):pass
    try:
        with inbox.engine.begin() as c:
            # Do not wait behind a protected economic writer to retire advisory
            # backlogs. SQLite still uses its ordinary write lock semantics.
            if c.dialect.name=="postgresql":
                owner=c.execute(sa.select(inbox.lanes).where(inbox.lanes.c.key==k).with_for_update(nowait=True)).mappings().one_or_none()
            else:
                owner=inbox._lock(c,k)
            if owner is None or owner["term"]!=term:return unproven
            row=c.execute(sa.select(e).where(e.c.lane_key==k,e.c.state=="CLAIMED",
                e.c.identity==claim.identity)).mappings().one_or_none()
            if row is None:return unproven
            item=inbox._verified_row(row,scope,Lane.ENTRY)
            payload,digest=encode(claim.item)
            if (event_identity(item)!=claim.identity or row["payload"]!=payload
                    or row["digest"]!=digest or row["term"]!=term
                    or not isinstance(claim.token,str) or not claim.token or row["token"]!=claim.token):
                return unproven
            def current():
                at=gate.clock()
                return (at if isinstance(at,datetime) and at.tzinfo is not None
                        and at.utcoffset() is not None and at>=initial
                        and gate.window.allows(scope,Lane.ENTRY,at)
                        and gate.window.allows(scope,Lane.ENTRY,item.event.observed_at)
                        and gate.window.start<=item.event.source_at
                        and qualifies(item,at) else None)
            if current() is None:return unproven
            account=sha256(scope.account.encode()).hexdigest()
            key=dict(market="US",account=account)
            if c.dialect.name=="postgresql":
                writer=c.execute(sa.select(g.writer).where(g._where(g.writer,key)).with_for_update(nowait=True)).mappings().one_or_none()
            else:
                writer=g._locked(c,g.writer,key,"term")
            if writer is None or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term:return unproven
            if _economic_conflicts(c,handoff,claim,account,reservation):return unproven
            if _fresh is not None and _fresh.extra_conflicts(c,account):return unproven
            now=current()
            if now is None:return unproven
            proof=dict(identity=claim.identity,event_digest=digest,lane_key=k,
                symbol=item.event.symbol,source_at=item.event.source_at.isoformat(),
                observed_at=item.event.observed_at.isoformat(),retired_at=now.isoformat(),
                lane_term=term,writer_term=writer_term,token_digest=sha256(claim.token.encode()).hexdigest())
            if _fresh is None:
                proof["proof_digest"]=sha256(_dump(["US_EXPIRED_UNLINKED_ADVISORY_V1",proof]).encode()).hexdigest()
            else:proof=_fresh.proof(proof)
            result=c.execute(e.update().where(e.c.id==row["id"],e.c.state=="CLAIMED",
                e.c.token==claim.token,e.c.term==term,e.c.identity==claim.identity,
                e.c.payload==payload,e.c.digest==digest).values(
                state="NO_ORDER",token=None,term=None,no_order_reason=reason))
            if result.rowcount!=1:raise Changed()
            table=handoff.expiries if _fresh is None else _fresh.table
            c.execute(table.insert().values(**proof))
            after=current()
            if after is None or after<now:raise Changed()
            return success
    except (Changed,sa.exc.SQLAlchemyError,ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
        return unproven
