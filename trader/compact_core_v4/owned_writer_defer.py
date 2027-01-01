"""Private in-process scheduling evidence only. No reservation or retry authority.

A fresh evaluator still passes the ordinary gateway on every invocation. The
claim remains durable and untouched if deadline, owner or linkage is unproved.
"""
from dataclasses import dataclass
from contextvars import ContextVar
from datetime import datetime
from time import monotonic
from hashlib import sha256
import sqlalchemy as sa

from .decision_events import Lane,ClockSource
from .decision_payload import encode
from .local_no_send import pretrade_no_send_conflict

_ACTIVE=ContextVar("isolated_writer_defer_capture",default=None)

@dataclass(frozen=True)
class _DeferredWriter:
    handoff: object
    claim: object
    identity: object
    attempt: str
    client: str
    term: int
    deadline: datetime

class _Capture:
    def __init__(self,handoff,claim):
        self.handoff=handoff;self.claim=claim;self.marker=None;self.count=0

def begin(handoff,claim):
    prior=_ACTIVE.get()
    if prior is not None:
        prior.count+=1;prior.marker=None
        return None,None
    c=_Capture(handoff,claim)
    return c,_ACTIVE.set(c)

def end(token):
    if token is not None:_ACTIVE.reset(token)

def note(handoff,claim,identity,attempt,client,term,deadline):
    # Called only from the exact writer acquisition exception handler AFTER
    # engine.begin rollback. No evaluator return value can install a marker.
    c=_ACTIVE.get()
    if c is None:return
    if c.handoff is not handoff or c.claim is not claim:
        c.count+=1;c.marker=None;return
    c.count+=1
    if c.count!=1:
        c.marker=None;return
    if (not isinstance(deadline,datetime) or deadline.tzinfo is None or deadline.utcoffset() is None
            or type(term) is not int or not all(isinstance(x,str) and x for x in (attempt,client))):return
    c.marker=_DeferredWriter(handoff,claim,identity,attempt,client,term,deadline)

def fresh(owner,m):
    claim=m.claim;evt=claim.item.event;rt=owner._rt
    if (m.handoff is not rt._sell or m.term!=owner._term or claim.term!=owner._term
            or claim.scope!=rt._scope or claim.lane is not Lane.PB1_PROTECTION
            or evt.clock_source is not ClockSource.NATIVE_EXCHANGE
            or evt.symbol not in rt._workset.pb1_holdings
            or not owner._owned_balance_active()):return None
    try:
        now=owner._source_clock()
        if not isinstance(now,datetime) or now.tzinfo is None or now.utcoffset() is None or not evt.observed_at<=now<m.deadline:return None
        if not owner._protection_gate().allows_item(claim.item):return None
        if not m.handoff._native_quote_fence.current(evt):return None
        q=owner._bridge._supervisor.gate.read(rt._scope,evt.symbol,now=now,
            max_source_age=m.deadline-evt.source_at,max_observed_age=m.deadline-evt.observed_at,
            require_two_sided=False)
        if q!=claim.item.quote:return None
        return now
    except (ValueError,TypeError,AttributeError,RuntimeError,ArithmeticError):return None

def retained(owner,m):
    """One current read-only repeatable snapshot, no lane/writer held over I/O.

    This is an optional scheduling filter, not atomic transport/no-send proof;
    the existing writer/lane/native checks remain the sole admission authority.
    """
    started=monotonic()
    if fresh(owner,m) is None:return False
    rt=owner._rt;g=rt._gateway;h=m.handoff;claim=m.claim;scope=claim.scope
    inbox=rt._inbox;e=inbox.events;l=inbox.lanes
    k=inbox.key(scope,claim.lane);p,d=encode(claim.item)
    a,t,r=g.actions,g.attempts,g.reservations
    buy=g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
    buy_out=inbox.metadata.tables.get("cc_v4_iso_buy_advisory")
    if buy is None or buy_out is None:return False
    identity=m.identity;action=identity.action_key;attempt=m.attempt;client=m.client
    scopekey=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
    physical={**scopekey,"symbol":claim.item.event.symbol}
    if (identity.env!="practice" or identity.market!=scope.market or identity.account_id!=scopekey["account"]
            or identity.trading_epoch_id!=scope.epoch or identity.trade_date!=scope.trading_date
            or identity.action_instance is not None
            or (identity.strategy_owner,identity.action)!=(
                ("PB1","SELL:HARD_STOP:FULL_EXIT") if scope.market=="KR" else ("US_STANDARD","SELL:HARD_STOP_FULL_EXIT"))):
        return False
    def exists(table,*pred):return sa.exists(sa.select(sa.literal(1)).select_from(table).where(*pred))
    def keys(table):return sa.or_(table.c.attempt_id==attempt,table.c.action_key==action)
    try:
        with g.engine.connect().execution_options(isolation_level="REPEATABLE READ") as c:
            if c.dialect.name!="postgresql":return False
            with c.begin():
                c.execute(sa.text("SET TRANSACTION READ ONLY"))
                c.execute(sa.text("SET LOCAL statement_timeout='50ms'"))
                c.execute(sa.text("SET LOCAL lock_timeout='25ms'"))
                if pretrade_no_send_conflict(c,g,identity=identity,attempt_id=attempt,client_key=client):return False
                row=c.execute(sa.select(
                    exists(l,l.c.key==k,l.c.term==claim.term),
                    exists(inbox.symbols,inbox.symbols.c.lane_key==k,inbox.symbols.c.symbol==physical["symbol"]),
                    exists(e,e.c.lane_key==k,e.c.identity==claim.identity,e.c.symbol==physical["symbol"],
                        e.c.state=="CLAIMED",e.c.token==claim.token,e.c.term==claim.term,e.c.digest==d,e.c.payload==p,
                        e.c.no_order_reason.is_(None),e.c.coverage_digest.is_(None),e.c.coverage_proof.is_(None)),
                    exists(g.writer,g._where(g.writer,scopekey),g.writer.c.epoch==scope.epoch,g.writer.c.term==m.term),
                    sa.select(sa.func.count()).select_from(g.binding).where(g._where(g.binding,{**physical,"epoch":scope.epoch})).scalar_subquery(),
                    exists(g.binding,g._where(g.binding,{**physical,"epoch":scope.epoch,"owner":identity.strategy_owner,"lifecycle":identity.lifecycle_id})),
                    exists(a,a.c.action_key==action),
                    exists(t,keys(t)),
                    exists(r,sa.or_(keys(r),sa.and_(g._where(r,physical),sa.or_(r.c.client_key==client,r.c.terminal.is_(False))))),
                    exists(buy,sa.or_(keys(buy),sa.and_(g._where(buy,physical),sa.or_(buy.c.client_key==client,buy.c.terminal.is_(False))))),
                    exists(g.dispatch_journal,keys(g.dispatch_journal)),
                    exists(g.ack_bindings,sa.or_(g.ack_bindings.c.attempt_id==attempt,
                        sa.and_(g._where(g.ack_bindings,scopekey),g.ack_bindings.c.client_key==client))),
                    exists(g.receipts,sa.or_(g.receipts.c.attempt_id==attempt,
                        sa.and_(g._where(g.receipts,scopekey),g.receipts.c.body["observation"]["client_order_key"].as_string()==client),
                        sa.and_(g._where(g.receipts,physical),g.receipts.c.state.in_(("PENDING","CONFLICT"))))),
                    exists(g.local_no_send,keys(g.local_no_send)),
                    exists(g.cancel_proofs,g.cancel_proofs.c.attempt_id==attempt),
                    exists(g.us_order_clocks,g.us_order_clocks.c.attempt_id==attempt),
                    exists(h.outcomes,sa.or_(h.outcomes.c.identity==claim.identity,keys(h.outcomes))),
                    exists(buy_out,sa.or_(buy_out.c.identity==claim.identity,keys(buy_out)))
                )).one()
            return tuple(row[:6])==(True,True,True,True,1,True) and not any(row[6:]) and monotonic()-started<=.150 and fresh(owner,m) is not None
    except (sa.exc.SQLAlchemyError,ValueError,TypeError,KeyError,AttributeError):return False
