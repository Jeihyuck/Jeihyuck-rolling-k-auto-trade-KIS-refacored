"""Account-scoped isolated balance read retry; never an order authority.

No broker network or cached balance reuse. Failed reads are rate-shaped across
session runtime reconstruction. The only returned evidence is the current
complete, validated source read. A delayed GET cannot authorize anything.
"""
from dataclasses import dataclass
from datetime import datetime
from hashlib import sha256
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

    def poll(self, *, scope, writer_term, read_balance):
        if not isinstance(scope, Scope) or type(writer_term) is not int or writer_term < 1 or not callable(read_balance):
            raise ValueError("exact isolated account read required")
        started = self.clock()
        stamp = self._ms(started)
        key = dict(market=scope.market, account=sha256(scope.account.encode()).hexdigest())
        tbl = self.g.balance_poll_state
        token = uuid4().hex
        where = self.g._where(tbl, key)
        with self.g.engine.begin() as db:
            writer = self.g._locked(db, self.g.writer, key, "term")
            if not writer or writer["epoch"] != scope.epoch or writer["term"] != writer_term:
                return BalancePollResult("BALANCE_WRITER_FENCED")
            ins = pg_insert if db.dialect.name == "postgresql" else sqlite_insert
            db.execute(ins(tbl).values(**key, failures=0, next_ms=0).on_conflict_do_nothing())
            row = self.g._locked(db, tbl, key, "failures")
            # One read can be in flight per physical market/account. A crashed
            # read lease expires; old completion is token-fenced.
            if row["active_token"] and stamp < row["lease_until_ms"]:
                return BalancePollResult("BALANCE_READ_ACTIVE", retry_after_seconds=(row["lease_until_ms"]-stamp)/1000)
            if stamp < row["next_ms"]:
                return BalancePollResult("BALANCE_RETRY_DEFERRED", retry_after_seconds=(row["next_ms"]-stamp)/1000)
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
        with self.g.engine.begin() as db:
            writer = self.g._locked(db, self.g.writer, key, "term")
            row = self.g._locked(db, tbl, key, "failures")
            if not row or row["active_token"] != token:
                return BalancePollResult("BALANCE_READ_SUPERSEDED")
            current = writer and writer["epoch"] == scope.epoch and writer["term"] == writer_term
            if verified and current:
                db.execute(tbl.update().where(where).values(active_token=None,lease_until_ms=None,failures=0,next_ms=0))
                return BalancePollResult("BALANCE_SOURCE_VERIFIED", candidate)
            failures = min(row["failures"]+1,5)
            delay = min(60,5*2**(failures-1))
            db.execute(tbl.update().where(where).values(active_token=None,lease_until_ms=None,failures=failures,
                                                        next_ms=max(stamp,end_ms)+delay*1000))
        return BalancePollResult("BALANCE_SOURCE_UNVERIFIED",retry_after_seconds=delay)
