"""Account-scoped isolated balance read retry; never an order authority.

No broker network or cached balance reuse. Failed reads are rate-shaped across
session runtime reconstruction. The only returned evidence is the current
complete, validated source read. A delayed GET cannot authorize anything.
"""
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
from math import ceil
from uuid import uuid4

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

    @staticmethod
    def _ms(now):
        if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("aware clock required")
        return int(now.timestamp() * 1000)

    @staticmethod
    def _deferred(row, stamp):
        if row["active_token"] and stamp < row["lease_until_ms"]:
            return BalancePollResult("BALANCE_READ_ACTIVE", retry_after_seconds=(row["lease_until_ms"]-stamp)/1000)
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
                t.c.lease_until_ms,t.c.next_ms).select_from(w.outerjoin(t,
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

    def poll(self, *, scope, writer_term, read_balance):
        if not isinstance(scope, Scope) or type(writer_term) is not int or writer_term < 1 or not callable(read_balance):
            raise ValueError("exact isolated account read required")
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
            # One read can be in flight per physical market/account. A crashed
            # read lease expires; old completion is token-fenced.
            deferred=self._deferred(row,stamp)
            if deferred is not None:return deferred
            db.execute(tbl.update().where(where).values(active_token=token,lease_until_ms=stamp+30_000))
        # No DB lock is held across the isolated GET. Source failure must not
        # mutate positions, clear reservations or manufacture valid holdings.
        try:
            candidate = read_balance(scope)
        except Exception:
            candidate = None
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
            if not row or row["active_token"] != token:
                return BalancePollResult("BALANCE_READ_SUPERSEDED")
            current = writer and writer["epoch"] == scope.epoch and writer["term"] == writer_term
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
                    verified_token=source_token,verified_source_digest=source_digest,verified_roster=roster))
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
                                                        next_ms=next_ms,**invalidated))
        return BalancePollResult("BALANCE_SOURCE_CIRCUIT_OPEN" if circuit_ms is not None and current
            else "BALANCE_SOURCE_UNVERIFIED",retry_after_seconds=(next_ms-end_ms)/1000)


@dataclass(frozen=True)
class AccountCustodyRefreshResult:
    source_status: str
    outcomes: tuple[tuple[str,str],...]=()
    snapshots: tuple[tuple[str,str],...]=()
    retry_after_seconds: float=0.0
    new_holding_admissions: tuple[tuple[str,str],...]=()


def refresh_pb1_custody_from_account(*,gateway,custody_refresh,workset,writer_term,clock,read_balance,_additional_symbols=None):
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
    by_symbol={}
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
        for row in rows:by_symbol.setdefault(row.symbol,[]).append(row)
        return read_balance(read_scope)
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
        if len(before)!=1 or before[0].owner!=owner:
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
    return AccountCustodyRefreshResult(result.status,tuple(outcomes),tuple(snapshots))
