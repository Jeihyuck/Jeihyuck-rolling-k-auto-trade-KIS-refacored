"""Account-scoped isolated balance read retry; never an order authority.

No broker network or cached balance reuse. Failed reads are rate-shaped across
session runtime reconstruction. The only returned evidence is the current
complete, validated source read. A delayed GET cannot authorize anything.
"""
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from math import ceil,isfinite
from uuid import uuid4
from time import monotonic

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert

from .decision_events import Scope
from .recovery_sources import OriginalBalance
from .reservation_gateway import IsolatedReservationGateway


@dataclass(frozen=True)
class BalancePollResult:
    status: str
    balance: OriginalBalance | None = None
    retry_after_seconds: float = 0.0
    source_token: str | None = None


@dataclass(frozen=True)
class BalanceCircuitWitness:
    """Isolated source adapter's local circuit horizon, never balance proof.

    This witness describes a pre-existing local refusal, not a new HTTP
    failure. It must not increase the failure counter or extend retry time.

    Only the exact KR account balance GET is supported. Other endpoints and
    malformed/stale observations retain generic failure pacing.
    """
    scope: Scope
    observed_at: datetime
    retry_at: datetime
    endpoint: str

    def verified_retry_ms(self,scope,started,ended):
        if (self.scope!=scope or scope.market!="KR"
                or self.endpoint!="GET /uapi/domestic-stock/v1/trading/inquire-balance"):
            return None
        try:
            if (not isinstance(self.observed_at,datetime) or self.observed_at.utcoffset() is None
                    or not isinstance(self.retry_at,datetime) or self.retry_at.utcoffset() is None
                    or not started<=self.observed_at<=ended<self.retry_at):
                return None
            return ceil(self.retry_at.timestamp()*1000)
        except (ValueError,TypeError,OverflowError,OSError):
            return None


class IsolatedBalancePoll:
    def __init__(self, gateway, clock):
        if not isinstance(gateway, IsolatedReservationGateway) or not callable(clock):
            raise ValueError("isolated gateway and clock required")
        self.g, self.clock = gateway, clock
        self._elapsed_clock=monotonic

    @staticmethod
    def _ms(now):
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("aware clock required")
        return int(now.timestamp() * 1000)

    @staticmethod
    def _deferred(row, stamp):
        if (row["active_token"] is not None or row["lease_until_ms"] is not None
                or row["physical_token"] is not None
                or row["physical_process_owner"] is not None or row["physical_epoch"] is not None
                or row["physical_term"] is not None or row["physical_kind"] is not None):
            # An expired logical deadline does not prove the physical GET
            # stopped. It still blocks another account source callback.
            until=row["lease_until_ms"]
            return BalancePollResult("BALANCE_READ_ACTIVE",retry_after_seconds=max(1.,(until-stamp)/1000)
                if type(until) is int else 1.)
        if row["next_ms"] is not None and stamp < row["next_ms"]:
            return BalancePollResult("BALANCE_RETRY_DEFERRED", retry_after_seconds=(row["next_ms"]-stamp)/1000)
        return None

    def _preview(self, key):
        """One consistent read-only denial snapshot, never grants a lease.

        A concurrent completion may change the next poll's result, just as it
        can after a locked read returns. Only an existing active/deferred
        state may skip the writer lock. Every eligible call revalidates
        writer and lease state in the existing transaction before source I/O.
        """
        w,t=self.g.writer,self.g.balance_poll_state
        with self.g.engine.connect() as db:
            return db.execute(sa.select(w.c.epoch,w.c.term,t.c.active_token,
                t.c.lease_until_ms,t.c.next_ms,t.c.physical_token,t.c.physical_process_owner,
                t.c.physical_epoch,t.c.physical_term,t.c.physical_kind).select_from(w.outerjoin(t,
                    sa.and_(w.c.market==t.c.market,w.c.account==t.c.account)))
                .where(self.g._where(w,key))).mappings().one_or_none()

    def _preview_read(self,scope,writer_term):
        """Canonical read-only deferral, including an initially empty roster."""
        started=self.clock()
        stamp=self._ms(started)
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        preview=self._preview(key)
        if preview is None or preview["epoch"]!=scope.epoch or preview["term"]!=writer_term:
            return key,started,stamp,BalancePollResult("BALANCE_WRITER_FENCED")
        if self._deferred(preview,stamp) is not None:
            # A delayed DB read must not report an expired horizon.
            observed=self.clock()
            current_stamp=self._ms(observed)
            if current_stamp>=stamp:
                deferred=self._deferred(preview,current_stamp)
                if deferred is not None:return key,started,stamp,deferred
                started,stamp=observed,current_stamp
        return key,started,stamp,None

    def poll(self, *, scope, writer_term, read_balance,_close_owner=None):
        if not isinstance(scope, Scope) or type(writer_term) is not int or writer_term < 1 or not callable(read_balance):
            raise ValueError("exact isolated account read required")
        if _close_owner is not None:
            from .owned_close_zero_custody import _CloseSourceOwner
            if type(_close_owner) is not _CloseSourceOwner:return BalancePollResult("BALANCE_CLOSE_OWNER_UNPROVEN")
        started_mono=self._elapsed_clock()
        key,started,stamp,deferred=self._preview_read(scope,writer_term)
        if deferred is not None:return deferred
        tbl=self.g.balance_poll_state
        token = uuid4().hex
        where = self.g._where(tbl, key)
        with self.g.engine.begin() as db:
            writer = self.g._locked(db, self.g.writer, key, "term")
            if not writer or writer["epoch"] != scope.epoch or writer["term"] != writer_term:
                return BalancePollResult("BALANCE_WRITER_FENCED")
            row = self.g._locked(db, tbl, key, "failures")
            if row is None:
                ins = pg_insert if db.dialect.name == "postgresql" else sqlite_insert
                db.execute(ins(tbl).values(**key, failures=0, next_ms=0).on_conflict_do_nothing())
                row = self.g._locked(db, tbl, key, "failures")
            # One physical read per market/account, even after logical
            # deadline expiry. Only actual callback completion releases it.
            deferred=self._deferred(row,stamp)
            if deferred is not None:return deferred
            if _close_owner is not None and not _close_owner.locked(db,gateway=self.g,scope=scope,writer_term=writer_term):
                return BalancePollResult("BALANCE_CLOSE_OWNER_UNPROVEN")
            db.execute(tbl.update().where(where).values(active_token=token,lease_until_ms=stamp+30_000,
                physical_token=token,physical_epoch=scope.epoch,physical_term=writer_term,physical_kind="POLL"))
        # No DB lock is held across the isolated GET. Source failure must not
        # mutate positions, clear reservations or manufacture valid holdings.
        try:
            candidate = read_balance(scope)
        except Exception:
            candidate = None
        end_ms=None
        try:
            ended = self.clock()
            end_ms = self._ms(ended)
            verified = (stamp <= end_ms < stamp+30_000 and isinstance(candidate, OriginalBalance)
                        and candidate.verified(market=scope.market,account_scope=key["account"],epoch=scope.epoch,
                                               trade_date=scope.trading_date,started=started,ended=ended))
            circuit_ms=(candidate.verified_retry_ms(scope,started,ended)
                        if stamp<=end_ms<stamp+30_000 and type(candidate) is BalanceCircuitWitness else None)
            with self.g.engine.begin() as db:
                writer = self.g._locked(db, self.g.writer, key, "term")
                row = self.g._locked(db, tbl, key, "failures")
                if not self._physical_matches(row,scope,writer_term,token,"POLL"):
                    return BalancePollResult("BALANCE_READ_SUPERSEDED")
                if row["active_token"]!=token:
                    # This exact callback has returned, but an inconsistent
                    # logical token is not authority to mutate another read.
                    db.execute(tbl.update().where(where,tbl.c.physical_token==token).values(**self._physical_clear()))
                    return BalancePollResult("BALANCE_READ_SUPERSEDED")
                current = writer and writer["epoch"] == scope.epoch and writer["term"] == writer_term
                if _close_owner is not None:
                    try:
                        close_current=current and _close_owner.locked(db,gateway=self.g,scope=scope,
                            writer_term=writer_term,account=candidate if verified else None)
                    except RuntimeError as exc:
                        raise ValueError("retired close owner completion unproven") from exc
                else:close_current=True
                if not close_current:
                    # Known synchronous callback returned. This exact token
                    # alone retires, preserving prior generation/failure
                    # counters. A newer WS owner does not inherit old CLOSE
                    # observation, even before an execution writer change.
                    db.execute(tbl.update().where(where,tbl.c.active_token==token,tbl.c.physical_token==token)
                        .values(active_token=None,lease_until_ms=None,**self._physical_clear()))
                    return BalancePollResult("BALANCE_CLOSE_OWNER_UNPROVEN")
                if verified and current:
                    # A complete new GET supersedes older KR/US symbol evidence,
                    # including an omitted symbol and a read at the same clock.
                    # No new token on intentional skip or failed/partial GET.
                    source_token=token
                    source_digest=None; roster=None
                    if source_token is not None:
                        from .balance_custody_evidence import account_source_digest
                        source_digest=account_source_digest(scope,writer_term,source_token,
                            candidate.observed_at.isoformat(),candidate.rows_sha256)
                        if scope.market=="US":
                            # Exact US full native roster, including verified empty.
                            # KR uses the same generation/digest without this roster.
                            roster=dict(observed=candidate.observed_at.isoformat(),rows_sha256=candidate.rows_sha256,
                                rows=[[r.symbol,r.holding,r.orderable] for r in candidate.rows])
                    db.execute(tbl.update().where(where).values(active_token=None,lease_until_ms=None,failures=0,next_ms=0,
                        verified_token=source_token,verified_source_digest=source_digest,verified_roster=roster,**self._physical_clear()))
                    if _close_owner is not None:
                        try:close_current=_close_owner.current(candidate)
                        except RuntimeError as exc:
                            raise ValueError("retired close source completion unproven") from exc
                        if not close_current:
                            # Roll back the source publication if a caller clock
                            # or elapsed wait consumes its TTL before commit.
                            raise ValueError("retired close source expired before publication")
                    return BalancePollResult("BALANCE_SOURCE_VERIFIED", candidate,source_token=source_token)
                if circuit_ms is not None and current:
                    # A valid local denial reports an already-existing horizon.
                    # This lease could only be acquired after earlier pacing
                    # elapsed. Do not count another failed HTTP attempt or add
                    # a new backoff beyond the source's witnessed release.
                    failures=row["failures"]
                    next_ms=circuit_ms
                else:
                    failures = min(row["failures"]+1,5)
                    delay = min(60,5*2**(failures-1))
                    next_ms=max(stamp,end_ms)+delay*1000
                # A newly attempted KR read, failed/partial or exact circuit
                # refusal, invalidates old account-derived authority. Deferral
                # returns above without changing the source generation.
                invalidated=(dict(verified_token=None,verified_source_digest=None)
                             if scope.market=="KR" else {})
                db.execute(tbl.update().where(where).values(active_token=None,lease_until_ms=None,failures=failures,
                                                            next_ms=next_ms,**invalidated,**self._physical_clear()))
            return BalancePollResult("BALANCE_SOURCE_CIRCUIT_OPEN" if circuit_ms is not None and current
                else "BALANCE_SOURCE_UNVERIFIED",retry_after_seconds=(next_ms-end_ms)/1000)

        except (ValueError,TypeError,AttributeError,ArithmeticError,OSError,sa.exc.SQLAlchemyError):
            # The synchronous callback has definitely returned/raised.
            # Exact cleanup handles local post-return clock/DB failures;
            # it cannot publish evidence or clear an unproven other owner.
            # Do not start the failure cooldown at GET start. If its
            # return clock failed, the independent elapsed-time estimate
            # conservatively preserves the actual time spent in callback.
            try:
                elapsed=self._elapsed_clock()-started_mono
                estimated=stamp+ceil(elapsed*1000) if isfinite(elapsed) and elapsed>=0 else None
            except (ValueError,TypeError,ArithmeticError):
                estimated=None
            known=[x for x in (end_ms,estimated) if type(x) is int and x>=stamp]
            # Optional CLOSE source never changes the previous source or
            # retry horizon when local completion/retired-owner proof fails.
            # The synchronous callback has already returned; no TTL guess.
            retry=(self._retire_returned_poll(scope,writer_term,token,max(known) if known else stamp,_close_only=True)
                   if _close_owner is not None else
                   self._retire_returned_poll(scope,writer_term,token,max(known)) if known else 1.)
            return BalancePollResult("BALANCE_SOURCE_COMPLETION_UNPROVEN",retry_after_seconds=retry)


    @staticmethod
    def _physical_matches(row,scope,term,token,kind,_process_owner=None):
        if not (row is not None and row["physical_token"]==token and row["physical_epoch"]==scope.epoch
                and type(row["physical_term"]) is int and row["physical_term"]==term and row["physical_kind"]==kind):
            return False
        if _process_owner is None:return row["physical_process_owner"] is None
        from .recovery_process_binding import _exact_process_metadata
        return _exact_process_metadata(row["physical_process_owner"],_process_owner.metadata())

    @staticmethod
    def _physical_clear():
        return dict(physical_token=None,physical_epoch=None,physical_term=None,physical_kind=None,physical_process_owner=None)

    def _retire_returned_poll(self,scope,term,token,failed_at,*,_close_only=False):
        """Best effort exact cleanup only after synchronous callback return.

        Never clear a physically uncertain token, never reuse prior proof as
        new data. If DB cleanup cannot be proved the durable fence survives.
        """
        from .recovery_budget import BoundaryRecoveryBudget,RecoveryBudgetExpired
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        tbl=self.g.balance_poll_state;where=self.g._where(tbl,key)
        try:
            with self.g.engine.begin() as db:
                budget=BoundaryRecoveryBudget(monotonic()+1.)
                budget.prepare(db,"returned_poll_physical_release")
                if self.g._locked(db,self.g.writer,key,"term") is None:return 1.
                row=self.g._locked(db,tbl,key,"failures")
                if not self._physical_matches(row,scope,term,token,"POLL"):return 1.
                if row["active_token"]!=token:
                    db.execute(tbl.update().where(where,tbl.c.physical_token==token).values(**self._physical_clear()))
                    return 1.
                if _close_only:
                    db.execute(tbl.update().where(where,tbl.c.physical_token==token,tbl.c.active_token==token)
                        .values(active_token=None,lease_until_ms=None,**self._physical_clear()))
                    return 1.
                failures=min(row["failures"]+1,5);delay=min(60,5*2**(failures-1))
                retry_at=max(failed_at,row["next_ms"] or 0)+delay*1000
                invalidated=(dict(verified_token=None,verified_source_digest=None) if scope.market=="KR" else {})
                db.execute(tbl.update().where(where,tbl.c.physical_token==token,tbl.c.active_token==token)
                    .values(active_token=None,lease_until_ms=None,failures=failures,next_ms=retry_at,
                        **self._physical_clear(),**invalidated))
                return (retry_at-failed_at)/1000
        except (RecoveryBudgetExpired,ValueError,TypeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return 1.

    def _begin_boundary_balance(self,*,scope,writer_term,budget,_process_owner=None):
        """Same physical account arbiter for Stage4's independent balance GET.

        Boundary proof is not a periodic custody refresh and never publishes
        an ordinary balance generation. It honors existing account backoff.
        No TTL-only takeover, including across writer term replacement.
        """
        if not isinstance(scope,Scope) or type(writer_term) is not int or writer_term<1:
            return "BALANCE_WRITER_FENCED",None
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        tbl=self.g.balance_poll_state;where=self.g._where(tbl,key);token=uuid4().hex
        if _process_owner is not None:
            from .recovery_process_binding import _OwnedChildBalance
            if (type(_process_owner) is not _OwnedChildBalance or not _process_owner.current_child()
                    or _process_owner.scope!=scope or _process_owner.writer_term!=writer_term):
                return "BALANCE_PHYSICAL_PROCESS_UNPROVEN",None
            token=_process_owner.physical_token
        with self.g.engine.begin() as db:
            budget.prepare(db,"boundary_physical_balance_claim")
            writer=self.g._locked(db,self.g.writer,key,"term")
            if not writer or writer["epoch"]!=scope.epoch or writer["term"]!=writer_term:
                return "BALANCE_WRITER_FENCED",None
            row=self.g._locked(db,tbl,key,"failures")
            if row is None:
                ins=pg_insert if db.dialect.name=="postgresql" else sqlite_insert
                db.execute(ins(tbl).values(**key,failures=0,next_ms=0).on_conflict_do_nothing())
                row=self.g._locked(db,tbl,key,"failures")
            deferred=self._deferred(row,self._ms(self.clock()))
            if deferred is not None:return deferred.status,None
            if _process_owner is not None:
                budget.prepare(db,"boundary_physical_process_cursor")
                cursor=self.g._locked(db,self.g.recovery_cursor,key,"market")
                if not _process_owner.matches_cursor(cursor) or not _process_owner.current_child():
                    return "BALANCE_PHYSICAL_PROCESS_UNPROVEN",None
            budget.require("boundary_physical_balance_claimed")
            db.execute(tbl.update().where(where).values(physical_token=token,physical_epoch=scope.epoch,
                physical_term=writer_term,physical_kind="BOUNDARY",
                physical_process_owner=None if _process_owner is None else _process_owner.metadata()))
        return "BALANCE_PHYSICAL_READ_OWNED",token

    def _end_boundary_balance(self,*,scope,writer_term,token,_process_owner=None):
        """Only the exact now-returned callback releases physical ownership.

        A new writer term cannot steal an in-flight token. After actual
        callback return, release only this token (even if its former writer
        term changed). A failed cleanup leaves durable source fenced.
        """
        from .recovery_budget import BoundaryRecoveryBudget,RecoveryBudgetExpired
        key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
        tbl=self.g.balance_poll_state
        try:
            with self.g.engine.begin() as db:
                budget=BoundaryRecoveryBudget(monotonic()+1.)
                budget.prepare(db,"boundary_physical_balance_release")
                if self.g._locked(db,self.g.writer,key,"term") is None:return False
                row=self.g._locked(db,tbl,key,"failures")
                if not self._physical_matches(row,scope,writer_term,token,"BOUNDARY",_process_owner):return False
                return db.execute(tbl.update().where(self.g._where(tbl,key),tbl.c.physical_token==token)
                    .values(**self._physical_clear())).rowcount==1
        except (RecoveryBudgetExpired,sa.exc.SQLAlchemyError):return False


    def run_boundary_balance(self,*,scope,writer_term,budget,read,_process_owner=None):
        """Own the synchronous callback; never expose a force-release API."""
        if not callable(read):raise ValueError("exact boundary balance callback required")
        status,token=self._begin_boundary_balance(scope=scope,writer_term=writer_term,budget=budget,_process_owner=_process_owner)
        if token is None:return status,None
        try:
            value=read()
        finally:
            released=self._end_boundary_balance(scope=scope,writer_term=writer_term,token=token,_process_owner=_process_owner)
        return ("BALANCE_PHYSICAL_READ_RETURNED",value) if released else ("BALANCE_PHYSICAL_RELEASE_UNPROVEN",None)


@dataclass(frozen=True)
class AccountCustodyRefreshResult:
    source_status: str
    outcomes: tuple[tuple[str,str],...]=()
    snapshots: tuple[tuple[str,str],...]=()
    retry_after_seconds: float=0.0
    new_holding_admissions: tuple[tuple[str,str],...]=()
    # Actual original complete account observation; never completion-time
    # proxy. Optional immutable diagnostic/hint provenance only.
    source_observed_at: datetime | None = None
    source_token: str | None = None


def refresh_pb1_custody_from_account(*,gateway,custody_refresh,workset,writer_term,clock,read_balance,_additional_symbols=None,_owned_zero=None):
    """One original account GET, revision-fenced ordinary-position handoff.

    Dedicated Infinite holdings retain their own native receipt/cycle route.
    A missing symbol is not assumed to be zero. No holdings, economic ledger,
    or order authority are inferred, and each existing symbol is independent.
    """
    scope=workset.scope
    key=dict(market=scope.market,account=sha256(scope.account.encode()).hexdigest())
    owner="PB1" if scope.market=="KR" else "US_STANDARD"
    dedicated="122630" if scope.market=="KR" else "TQQQ"
    symbols=sorted(workset.pb1_holdings-workset.infinite_holdings-{dedicated})
    if not symbols:
        return AccountCustodyRefreshResult("BALANCE_NO_ORDINARY_HOLDINGS")
    # Take the exact revision BEFORE the network read and release DB locks.
    # The refresh kernel rechecks revision, binding, writer and pending orders.
    c,b=gateway.custody,gateway.binding
    by_symbol={};zero_rows={};zero_source=[]
    def read_with_revision(read_scope):
        nonlocal symbols
        # The KR runtime may prove newly settled ordinary holdings while
        # this existing account lease is held. Keep all original symbols;
        # dedicated strategies remain excluded. Deferred wakes never call it.
        if _additional_symbols is not None:
            additional=_additional_symbols()
            if isinstance(additional,frozenset):
                symbols=sorted(set(symbols)|(additional-workset.infinite_holdings-{dedicated}))
        # A deferred or competing source read need not requery all ordinary
        # holdings. Capture revision only after the one read lease is owned,
        # still strictly BEFORE the original account read.
        with gateway.engine.connect() as db:
            rows=db.execute(sa.select(c.c.symbol,c.c.revision,c.c.snapshot_id,b.c.owner,b.c.lifecycle)
                .select_from(c.join(b,sa.and_(c.c.market==b.c.market,c.c.account==b.c.account,c.c.symbol==b.c.symbol)))
                .where(gateway._where(c,key),b.c.epoch==scope.epoch,c.c.symbol.in_(symbols),c.c.holding>0)).all()
            if _owned_zero is not None and scope.market=="US":
                for row in db.execute(sa.select(c.c.symbol,c.c.revision,c.c.snapshot_id,b.c.owner,b.c.lifecycle)
                    .select_from(c.join(b,sa.and_(c.c.market==b.c.market,c.c.account==b.c.account,c.c.symbol==b.c.symbol)))
                    .where(gateway._where(c,key),b.c.epoch==scope.epoch,c.c.symbol.in_(symbols),c.c.holding==0,
                        c.c.orderable==0,c.c.uncertain.is_(True))).all():
                    zero_rows.setdefault(row.symbol,[]).append(row)
        for row in rows:by_symbol.setdefault(row.symbol,[]).append(row)
        start=clock() if _owned_zero is not None else None
        value=read_balance(read_scope)
        if _owned_zero is not None and scope.market=="US":
            from .us_owned_zero_custody import OwnedUSZeroBalance
            if type(value) is OwnedUSZeroBalance:
                zero_source.append((value,start,clock()))
                return value.account
        return value
    if not callable(read_balance):
        raise ValueError("exact isolated account read required")
    result=IsolatedBalancePoll(gateway,clock).poll(scope=scope,writer_term=writer_term,read_balance=read_with_revision)
    if result.balance is None:
        return AccountCustodyRefreshResult(result.status,retry_after_seconds=result.retry_after_seconds)
    observed=result.balance.observed_at
    by_native={row.symbol:row for row in result.balance.rows}
    outcomes=[];snapshots=[]
    for symbol in symbols:
        before=by_symbol.get(symbol,())
        native=by_native.get(symbol)
        zeros=zero_rows.get(symbol,())
        if (not before and len(zeros)==1 and zeros[0].owner==owner and len(zero_source)==1
                and native is not None and native.holding==native.orderable==0 and _owned_zero is not None):
            from .us_owned_zero_custody import _OwnedZeroProof,_ZeroLost
            from .us_new_holding_admission import NativeAdmissionContext
            runtime,cadence,driver=_owned_zero
            row=zeros[0];proof=_OwnedZeroProof(NativeAdmissionContext(result.source_token,observed,runtime,cadence,driver),zero_source[0][0],row,zero_source[0][1],zero_source[0][2])
            snapshot="account-balance-"+uuid4().hex
            try:
                status=custody_refresh.refresh(scope=scope,symbol=symbol,writer_term=writer_term,
                    expected_revision=row.revision,previous_snapshot_id=row.snapshot_id,new_snapshot_id=snapshot,
                    broker_holding=0,broker_orderable=0,verified_fresh_custody=True,
                    _balance_fence=(clock,observed,owner,row.lifecycle,result.source_token,result.balance.rows_sha256),_owned_zero=proof)
            except (_ZeroLost,sa.exc.SQLAlchemyError):status="US_OWNED_ZERO_PROOF_UNPROVEN"
            # Zero is never a protection/order snapshot hint.
        elif len(before)!=1 or before[0].owner!=owner:
            status="BALANCE_OWNER_UNPROVEN"
        elif native is None:
            status="BALANCE_SYMBOL_MISSING"
        else:
            row=before[0]
            snapshot="account-balance-"+uuid4().hex
            status=custody_refresh.refresh(scope=scope,symbol=symbol,writer_term=writer_term,
                expected_revision=row.revision,previous_snapshot_id=row.snapshot_id,
                new_snapshot_id=snapshot,broker_holding=native.holding,
                broker_orderable=native.orderable,verified_fresh_custody=True,
                _balance_fence=(clock,observed,owner,row.lifecycle,result.source_token,result.balance.rows_sha256))
            if status=="CUSTODY_REFRESHED_NO_ORDER_AUTHORITY":snapshots.append((symbol,snapshot))
        outcomes.append((symbol,status))
    return AccountCustodyRefreshResult(result.status,tuple(outcomes),tuple(snapshots),
        source_observed_at=observed,source_token=result.source_token)
