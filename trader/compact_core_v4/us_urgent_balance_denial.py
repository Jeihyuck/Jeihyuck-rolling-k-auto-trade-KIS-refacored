"""Retire only an exact never-reserved native US urgent advisory on expiry.

Called after the ordinary gateway's CUSTODY_UNPROVEN result with its same
account writer/custody lock and the exact durable lane claim still held.
This changes only an advisory, never an economic claim or dispatch authority.
"""
from datetime import datetime,timedelta
from hashlib import sha256
import sqlalchemy as sa

from .decision_events import ClockSource,EventKind,Lane
from .balance_custody_evidence import account_source_digest
from .us_hard_stop_protection import USHardStopAdvisory
from .us_session_gate import IsolatedUSSessionGate


REASON="US_NATIVE_HARD_STOP_EXPIRED_BALANCE_NO_RESERVATION"


def retire_expired_urgent_advisory(c,h,claim,event,identity,attempt,client,qty,term,snapshot,advisory):
    scope=claim.scope
    native=claim.item.event
    if (not isinstance(h._session,IsolatedUSSessionGate) or scope.market!="US"
            or claim.lane is not Lane.PB1_PROTECTION or native.symbol=="TQQQ"
            or native.kind is not EventKind.QUOTE or native.source_id!="US_WS_COLLECTOR"
            or native.clock_source is not ClockSource.NATIVE_EXCHANGE
            or event["urgent_hard"] is not True or event["state"]!="CLAIMED"
            or event["coverage_proof"] is not None or event["coverage_digest"] is not None
            or event["no_order_reason"] is not None or event["token"]!=claim.token or event["term"]!=claim.term
            or type(advisory) is not USHardStopAdvisory or advisory.action!="hard_stop_full_exit"
            or type(advisory.sell_qty) is not int or advisory.sell_qty!=qty
            or identity.action!="SELL:HARD_STOP_FULL_EXIT" or identity.action_instance is not None
            or identity.strategy_owner!="US_STANDARD" or not snapshot.startswith("account-balance-")):
        return False
    g=h.gateway
    key=dict(market="US",account=sha256(scope.account.encode()).hexdigest())
    physical={**key,"symbol":native.symbol}
    row=c.execute(sa.select(g.custody).where(g._where(g.custody,physical))).mappings().one_or_none()
    if row is None or row["uncertain"] is not False or row["snapshot_id"]!=snapshot:
        return False
    proof=row["account_source_proof"]
    if not isinstance(proof,dict):return False
    try:
        expected=dict(snapshot=snapshot,market="US",account=key["account"],symbol=native.symbol,
            owner="US_STANDARD",lifecycle=identity.lifecycle_id,epoch=scope.epoch,date=scope.trading_date.isoformat(),
            term=term,revision=row["revision"],holding=row["holding"],orderable=row["orderable"])
        if (any(proof.get(k)!=v for k,v in expected.items())
                or any(type(proof.get(k)) is not int for k in ("term","revision","holding","orderable"))
                or not 0<qty<=row["orderable"]<=row["holding"]):return False
        observed=datetime.fromisoformat(proof["observed"])
        now=h._session.clock()
        if observed.tzinfo is None or observed.utcoffset() is None or now.tzinfo is None or now.utcoffset() is None:
            return False
        if now<observed+timedelta(seconds=30):return False
        token=proof["source_token"]
        digest=account_source_digest(scope,term,token,proof["observed"],proof["rows_sha256"])
        if proof["source_digest"]!=digest:return False
    except (KeyError,TypeError,ValueError,AttributeError,OverflowError):return False
    # Preserve the exact current source generation (a different source failure
    # remains unverified, not an expiry-only disposition).
    poll=g.balance_poll_state
    binding=g.binding
    a,t,r=g.actions,g.attempts,g.reservations
    buy=g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
    buy_out=h.inbox.metadata.tables.get("cc_v4_iso_buy_advisory")
    if buy is None or buy_out is None:return False
    action=identity.action_key
    def exists(table,*pred):return sa.exists(sa.select(sa.literal(1)).select_from(table).where(*pred))
    def identifiers(table,client_column):
        return sa.or_(table.c.attempt_id==attempt,table.c.action_key==action,client_column==client)
    ok=c.execute(sa.select(
        exists(g.writer,g._where(g.writer,key),g.writer.c.epoch==scope.epoch,g.writer.c.term==term),
        exists(poll,g._where(poll,key),poll.c.verified_token==token,poll.c.verified_source_digest==digest,
               poll.c.failures==0,poll.c.next_ms==0,poll.c.active_token.is_(None)),
        sa.select(sa.func.count()).select_from(binding).where(g._where(binding,{**physical,"epoch":scope.epoch})).scalar_subquery(),
        exists(binding,g._where(binding,{**physical,"epoch":scope.epoch,"owner":"US_STANDARD","lifecycle":identity.lifecycle_id})),
        exists(a,sa.or_(a.c.action_key==action,sa.and_(a.c.env=="practice",a.c.market=="US",
            a.c.account_id==key["account"],a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==identity.lifecycle_id,
            sa.or_(a.c.active_attempt_id.is_not(None),a.c.action_state.not_in(("SATISFIED","CANCELLED")))))),
        exists(t,identifiers(t,t.c.client_order_key)),
        exists(r,sa.or_(identifiers(r,r.c.client_key),sa.and_(g._where(r,physical),r.c.terminal.is_(False)))),
        exists(buy,sa.or_(identifiers(buy,buy.c.client_key),sa.and_(g._where(buy,physical),buy.c.terminal.is_(False)))),
        exists(g.dispatch_journal,sa.or_(g.dispatch_journal.c.attempt_id==attempt,g.dispatch_journal.c.action_key==action)),
        exists(g.ack_bindings,sa.or_(g.ack_bindings.c.attempt_id==attempt,g.ack_bindings.c.client_key==client)),
        exists(g.receipts,sa.or_(g.receipts.c.attempt_id==attempt,sa.and_(g._where(g.receipts,physical),g.receipts.c.state.in_(("PENDING","CONFLICT"))))),
        exists(g.local_no_send,identifiers(g.local_no_send,g.local_no_send.c.client_key)),
        exists(g.cancel_proofs,g.cancel_proofs.c.attempt_id==attempt),
        exists(g.us_order_clocks,g.us_order_clocks.c.attempt_id==attempt),
        exists(h.outcomes,sa.or_(h.outcomes.c.identity==claim.identity,identifiers(h.outcomes,h.outcomes.c.client_key))),
        exists(buy_out,sa.or_(buy_out.c.identity==claim.identity,identifiers(buy_out,buy_out.c.client_key))),
    )).one()
    if tuple(ok[:4])!=(True,True,1,True) or any(ok[4:]):return False
    e=h.inbox.events
    done=c.execute(e.update().where(e.c.id==event["id"],e.c.lane_key==event["lane_key"],
        e.c.identity==claim.identity,e.c.symbol==native.symbol,e.c.digest==event["digest"],
        e.c.payload==event["payload"],e.c.state=="CLAIMED",e.c.urgent_hard.is_(True),
        e.c.token==claim.token,e.c.term==claim.term).values(
            state="NO_ORDER",no_order_reason=REASON,token=None,term=None))
    if done.rowcount!=1:raise RuntimeError("urgent advisory expiry disposition lost")
    return True
