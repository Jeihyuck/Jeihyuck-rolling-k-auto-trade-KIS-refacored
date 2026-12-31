"""Bounded read-only original ACK review, even if current balance is uncertain.

A historical native order's identity is proved from its own durable action,
attempt, reservation and ACK, never from the currently held position. The
result is a diagnostic witness only: no terminalization, authorization or
economic mutation, and no actual external adapter is constructed here.
"""
from dataclasses import dataclass, replace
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
    # Last-confirmed local identity, not an account-wide live order proof.
    local_state_rechecked: bool = False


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
    if scope.market=="US":
        q=q.add_columns(a.c.action_state,a.c.target_qty,a.c.cumulative_filled_qty.label("action_filled"),
            a.c.remaining_target_qty,a.c.filled_qty_before_attempt,a.c.active_attempt_id,a.c.claim_conflicts,
            a.c.updated_at.label("action_updated_at"),t.c.attempt_no,t.c.attempt_state,t.c.authoritative,
            t.c.created_at.label("attempt_created_at"),t.c.updated_at.label("attempt_updated_at"),
            r.c.writer_term,r.c.native_economics_mode,k.c.native_receipt_digest,k.c.native_received_at)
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
    # An external source read can outlive the exact local ACK/attempt
    # identity. Keep source-day facts read-only and confirm the projected
    # local state once, in a fresh bounded SQL snapshot for the whole batch.
    # The current writer/custody is deliberately NOT an eligibility gate
    # for this historical original-day review.
    if scope.market!="US":return tuple(results)
    observed_labels={"BROKER_OPEN_REVIEW","BROKER_FULL_FILL_REVIEW",
        "BROKER_PARTIAL_CANCEL_REVIEW","BROKER_ZERO_CANCEL_REVIEW"}
    matched=[i for i,value in enumerate(results) if value.status in observed_labels]
    if not matched:return tuple(results)
    peer=k.alias("ack_preview_recheck_peer")
    alias_predicates=[]
    for i in matched:
        initial=rows[targets[i].attempt_id]
        aliases=original_book_number_aliases(scope.market,initial["broker_order_no"])
        if len(aliases)>1:
            # Alias list is from the exact prior identity. Any changed
            # identity in the final projection already denies this result.
            alias_predicates.append(sa.and_(r.c.attempt_id==initial["attempt_id"],
                sa.exists(sa.select(1).select_from(peer).where(
                    peer.c.attempt_id!=initial["attempt_id"],peer.c.market==scope.market,
                    peer.c.account==account,peer.c.trade_date==initial["trade_date"],
                    peer.c.exchange==initial["exchange"],peer.c.broker_order_no.in_(aliases)))))
    collision=sa.or_(*alias_predicates) if alias_predicates else sa.literal(False)
    recheck=q.add_columns(collision.label("recheck_alias_conflict"))
    def downgrade(label):
        for i in matched:results[i]=status(targets[i],label)
        return tuple(results)
    def check_clock(previous):
        try:
            value=now()
            if (not isinstance(value,datetime) or value.tzinfo is None or value.utcoffset() is None
                    or value.astimezone(zone).date()!=scope.trading_date or value<previous
                    or any(value<books[targets[i].identity.trade_date].observed_at for i in matched)):
                return None
            return value
        except Exception:
            return None
    try:
        checked=check_clock(at)
        if checked is None:return downgrade("LOCAL_ACK_RECHECK_UNPROVEN")
        budget.require("ack_preview_recheck_connect")
        with gateway.engine.connect() as c:
            budget.prepare(c,"ack_preview_recheck")
            fresh={row["attempt_id"]:dict(row) for row in c.execute(recheck).mappings().all()}
            budget.require("ack_preview_recheck_done")
        if check_clock(checked) is None:return downgrade("LOCAL_ACK_RECHECK_UNPROVEN")
        budget.require("ack_preview_recheck_clock_done")
    except RecoveryBudgetExpired:
        return downgrade("DEFERRED_BUDGET")
    except sa.exc.DBAPIError as exc:
        if (getattr(exc.orig,"sqlstate",None) or getattr(exc.orig,"pgcode",None)) in ("57014","55P03"):
            return downgrade("DEFERRED_BUDGET")
        raise
    # One final statement gave the local row and same-account alias proof
    # together. This is a last-confirmed snapshot, never a live-order
    # assertion, lock spanning the source, or settlement permission.
    for i in matched:
        target=targets[i];latest=fresh.get(target.attempt_id)
        conflict=latest.pop("recheck_alias_conflict",None) if latest is not None else None
        if latest is None or latest!=dict(rows[target.attempt_id]):
            results[i]=status(target,"LOCAL_ACK_STATE_CHANGED")
        elif conflict is not False:
            results[i]=status(target,"LOCAL_ACK_IDENTITY_CONFLICT")
        else:
            results[i]=replace(results[i],local_state_rechecked=True)
    return tuple(results)
