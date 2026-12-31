"""Bounded read-only original ACK review, even if current balance is uncertain.

A historical native order's identity is proved from its own durable action,
attempt, reservation and ACK, never from the currently held position. The
result is a diagnostic witness only: no terminalization, authorization or
economic mutation, and no actual external adapter is constructed here.
"""
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
from zoneinfo import ZoneInfo
import sqlalchemy as sa

from trader.execution_state import SemanticActionIdentity
from .boundary_recovery import RecoveryTarget, RecoverySourceUnavailable
from .decision_events import Scope
from .reservation_gateway import IsolatedReservationGateway
from .recovery_budget import BoundaryRecoveryBudget, RecoveryBudgetExpired
from .recovery_sources import OriginalBook, order_rows_digest, original_book_number, original_book_number_aliases


@dataclass(frozen=True)
class OriginalAckReview:
    attempt_id: str
    status: str
    original_date: date | None = None
    local_filled: int | None = None
    native_filled: int | None = None
    native_cancelled: int | None = None
    native_open: int | None = None
    native_notional: Decimal | None = None
    source_digest: str | None = None


def review_original_acks(gateway, *, scope, targets, read_original, now, budget):
    """At most four exact locally ACKed SELL attempts, one complete book/day.

    Missing, ambiguous, incomplete, late or mismatched evidence is never a
    nonexecution proof. Current account balance is deliberately not used for
    lookup or classification; any later mutation still needs fresh custody
    and independent exact settlement proof under the existing writer guard.
    """
    if (not isinstance(gateway,IsolatedReservationGateway) or not isinstance(scope,Scope)
            or not isinstance(budget,BoundaryRecoveryBudget) or not callable(read_original)
            or not callable(now) or not isinstance(targets,tuple) or len(targets)>4):
        raise ValueError("isolated bounded original ACK review required")
    account=sha256(scope.account.encode()).hexdigest()
    if (not all(isinstance(t,RecoveryTarget) and isinstance(t.identity,SemanticActionIdentity)
                and t.identity.env=="practice" and t.identity.account_id==account
                and t.identity.market==scope.market and type(t.identity.trade_date) is date
                and t.identity.trade_date<=scope.trading_date
                and isinstance(t.attempt_id,str) and t.attempt_id and isinstance(t.symbol,str) and t.symbol
                for t in targets) or len({t.attempt_id for t in targets})!=len(targets)):
        raise ValueError("exact original target required")
    at=now()
    zone=ZoneInfo("Asia/Seoul" if scope.market=="KR" else "America/New_York")
    if (not isinstance(at,datetime) or at.tzinfo is None or at.utcoffset() is None
            or at.astimezone(zone).date()!=scope.trading_date):
        raise ValueError("review clock scope mismatch")
    if not targets:return ()
    r,a,t,k=gateway.reservations,gateway.actions,gateway.attempts,gateway.ack_bindings
    q=sa.select(r.c.attempt_id,r.c.symbol,r.c.action_key,r.c.requested,r.c.filled,r.c.client_key,
                a.c.env,a.c.account_id,a.c.market,a.c.trading_epoch_id,a.c.strategy_owner,a.c.lifecycle_id,
                a.c.action,a.c.trade_date,a.c.action_instance,k.c.exchange,k.c.broker_order_no,k.c.proof_digest).select_from(
                    r.join(a,r.c.action_key==a.c.action_key).join(t,t.c.attempt_id==r.c.attempt_id)
                     .join(k,k.c.attempt_id==r.c.attempt_id)).where(
        r.c.market==scope.market,r.c.account==account,r.c.terminal.is_(False),
        r.c.attempt_id.in_([x.attempt_id for x in targets]),a.c.env=="practice",a.c.account_id==account,a.c.market==scope.market,
        a.c.active_attempt_id==r.c.attempt_id,a.c.claim_conflicts==0,a.c.trade_date<=scope.trading_date,
        t.c.action_key==a.c.action_key,t.c.authoritative.is_(True),t.c.attempt_state.in_(("ACKED","PARTIALLY_FILLED")),
        t.c.client_order_key==r.c.client_key,t.c.requested_qty==r.c.requested,
        t.c.cumulative_filled_qty==r.c.filled,
        k.c.market==scope.market,k.c.account==account,k.c.symbol==r.c.symbol,k.c.side=="SELL",
        k.c.trade_date==a.c.trade_date,k.c.client_key==r.c.client_key,
        k.c.broker_order_no!="",k.c.exchange!="",k.c.proof_digest!="")
    def status(target,label):return OriginalAckReview(target.attempt_id,label,target.identity.trade_date)
    try:
        budget.require("ack_preview_connect")
        with gateway.engine.connect() as c:
            budget.prepare(c,"ack_preview_local")
            rows={row["attempt_id"]:row for row in c.execute(q).mappings().all()}
            budget.require("ack_preview_local_done")
            # A prior raw ACK alias collision anywhere in the exact account,
            # session and exchange is not valid evidence even for a one-target
            # preview. One bounded identity query for the entire batch.
            numeric=[row for row in rows.values() if len(original_book_number_aliases(
                scope.market,row["broker_order_no"]))>1]
            conflicts=set()
            if numeric:
                budget.prepare(c,"ack_preview_aliases")
                peers=c.execute(sa.select(k.c.attempt_id,k.c.trade_date,k.c.exchange,k.c.broker_order_no).where(
                    k.c.market==scope.market,k.c.account==account,sa.or_(*[
                        sa.and_(k.c.trade_date==row["trade_date"],k.c.exchange==row["exchange"],
                                k.c.broker_order_no.in_(original_book_number_aliases(scope.market,row["broker_order_no"])))
                        for row in numeric]))).mappings().all()
                budget.require("ack_preview_aliases_done")
                for row in numeric:
                    if any(peer["attempt_id"]!=row["attempt_id"] and peer["trade_date"]==row["trade_date"]
                            and peer["exchange"]==row["exchange"] and original_book_number(scope.market,peer["broker_order_no"])
                            ==original_book_number(scope.market,row["broker_order_no"]) for peer in peers):
                        conflicts.add(row["attempt_id"])
    except RecoveryBudgetExpired:
        return tuple(status(t,"DEFERRED_BUDGET") for t in targets)
    except sa.exc.DBAPIError as exc:
        if (getattr(exc.orig,"sqlstate",None) or getattr(exc.orig,"pgcode",None)) in ("57014","55P03"):
            return tuple(status(t,"DEFERRED_BUDGET") for t in targets)
        raise
    results=[];books={};indexes={}
    for target in targets:
        ident=target.identity;day=ident.trade_date;row=rows.get(target.attempt_id)
        fields=("env","account_id","market","trading_epoch_id","strategy_owner","lifecycle_id","action","trade_date","action_instance")
        if row is None or row["symbol"]!=target.symbol or row["action_key"]!=ident.action_key or any(row[f]!=getattr(ident,f) for f in fields):
            results.append(status(target,"LOCAL_ACK_SCOPE_UNPROVEN"));continue
        if target.attempt_id in conflicts:
            results.append(status(target,"LOCAL_ACK_IDENTITY_CONFLICT"));continue
        try:
            budget.require("ack_preview_source")
            if day not in books:
                started=now()
                try:book=read_original(market=scope.market,account_scope=account,query_date=day,deadline_monotonic=budget.deadline)
                except RecoverySourceUnavailable:book=None
                ended=now();budget.require("ack_preview_received")
                books[day]=book if isinstance(book,OriginalBook) and book.verified(
                    market=scope.market,account_scope=account,query_date=day,started=started,ended=ended) else None
                if books[day] is not None:
                    indexes[day]={(o.exchange,original_book_number(scope.market,o.order_no)):o for o in book.rows}
        except RecoveryBudgetExpired:
            results.append(status(target,"DEFERRED_BUDGET"));continue
        book=books[day]
        if book is None:results.append(status(target,"ORIGINAL_BOOK_UNPROVEN"));continue
        original=indexes[day].get((row["exchange"],original_book_number(scope.market,row["broker_order_no"])))
        if original is None:results.append(status(target,"ORIGINAL_BOOK_NO_MATCH"));continue
        if (original.symbol!=target.symbol or original.side!="SELL" or original.requested!=row["requested"]
                or original.filled<row["filled"] or (scope.market=="KR" and original.notional!=original.notional.to_integral_value())):
            results.append(status(target,"ORIGINAL_IDENTITY_CONFLICT"));continue
        label=("BROKER_OPEN_REVIEW" if original.open_qty else
               "BROKER_FULL_FILL_REVIEW" if original.filled==original.requested else
               "BROKER_PARTIAL_CANCEL_REVIEW" if original.filled else "BROKER_ZERO_CANCEL_REVIEW")
        results.append(OriginalAckReview(target.attempt_id,label,day,row["filled"],original.filled,
            original.cancelled,original.open_qty,original.notional,book.rows_sha256))
    return tuple(results)
