"""Isolated durable WS lifecycle, never the quote hot path or live broker.

A claim is scoped to market/account, not the trading date or epoch: a new
session cannot overlap an unresolved old owner merely by changing its scope.
Verified stop is required before replacement. No expiry-based takeover, PID
guess, environment inheritance, broker connection, or production DB access.
"""
from hashlib import sha256
from pathlib import Path
from tempfile import gettempdir
import sqlalchemy as sa
from sqlalchemy.dialects import sqlite, postgresql

from .decision_events import Scope
from .decision_payload import _dump, _scope
from .ws_owner import WSOwner, WSPhase


class IsolatedWSLeaseRegistry:
    def __init__(self, engine):
        u = engine.url
        local_sqlite = u.get_backend_name() == "sqlite" and (u.database == ":memory:" or
            (u.database and Path(u.database).resolve().is_relative_to(Path(gettempdir()).resolve())))
        local_pg = u.get_backend_name() == "postgresql" and u.host in {"localhost", "127.0.0.1"} and u.database == "cc_v4_isolated"
        if not (local_sqlite or local_pg):
            raise ValueError("isolated WS lease DB only")
        self.engine = engine
        self.metadata = sa.MetaData()
        self.owners = sa.Table("cc_v4_iso_ws_owner", self.metadata,
            sa.Column("key", sa.String(64), primary_key=True),
            sa.Column("term", sa.BigInteger, nullable=False),
            sa.Column("active", sa.Boolean, nullable=False),
            sa.Column("token", sa.Text, nullable=True))
        self.generations = sa.Table("cc_v4_iso_ws_generation", self.metadata,
            sa.Column("key", sa.String(64), primary_key=True),
            sa.Column("generation_key", sa.String(64), primary_key=True))

    @staticmethod
    def key(scope):
        if not isinstance(scope, Scope):
            raise ValueError("explicit scope required")
        return sha256(_dump({"market":scope.market,"account":scope.account}).encode()).hexdigest()

    @staticmethod
    def token(owner):
        if not isinstance(owner, WSOwner) or owner.term > 2**63-1:
            raise ValueError("bounded owner term required")
        return _dump({"scope":_scope(owner.scope),"owner_id":owner.owner_id,
                      "generation":owner.generation,"term":owner.term})

    def acquire(self, owner, *, phase, subscriber_enabled, native_network_allowed,
                verified_owner, _allow_same_owner=True):
        token = self.token(owner)
        if not isinstance(phase, WSPhase) or any(type(v) is not bool for v in
                (subscriber_enabled, native_network_allowed, verified_owner)):
            raise ValueError("explicit phase and eligibility required")
        if phase is WSPhase.PREP_SCAN or not all((subscriber_enabled, native_network_allowed, verified_owner)):
            return False
        key = self.key(owner.scope)
        gen = sha256(owner.generation.encode()).hexdigest()
        with self.engine.begin() as c:
            insert = sqlite.insert if c.dialect.name == "sqlite" else postgresql.insert
            # A write first also serializes competing SQLite writers. In PG
            # the existing owner row is locked before generation history.
            c.execute(insert(self.owners).values(key=key,term=0,active=False,token=None)
                      .on_conflict_do_nothing(index_elements=["key"]))
            row = c.execute(sa.select(self.owners).where(self.owners.c.key==key)
                            .with_for_update()).mappings().one()
            if row["active"]:
                return _allow_same_owner and row["token"] == token and row["term"] == owner.term
            if owner.term <= row["term"]:
                return False
            claimed = c.execute(insert(self.generations).values(key=key,generation_key=gen)
                        .on_conflict_do_nothing(index_elements=["key","generation_key"]))
            if claimed.rowcount != 1:
                return False
            c.execute(self.owners.update().where(self.owners.c.key==key)
                      .values(term=owner.term,active=True,token=token))
            return True

    def acquire_fresh(self, owner, *, phase, subscriber_enabled, native_network_allowed, verified_owner):
        """Claim a new physical connection; an active identical token is not permission."""
        return self.acquire(owner,phase=phase,subscriber_enabled=subscriber_enabled,
                            native_network_allowed=native_network_allowed,verified_owner=verified_owner,
                            _allow_same_owner=False)

    def is_current(self, owner):
        """Read-only exact token check for supervisor lifecycle boundaries."""
        token = self.token(owner)
        with self.engine.connect() as c:
            return c.execute(sa.select(self.owners.c.key).where(
                self.owners.c.key==self.key(owner.scope), self.owners.c.active.is_(True),
                self.owners.c.term==owner.term, self.owners.c.token==token)).scalar_one_or_none() is not None

    def retire(self, owner, *, verified_disconnect):
        token = self.token(owner)
        if type(verified_disconnect) is not bool:
            raise ValueError("explicit stop evidence required")
        if not verified_disconnect:
            return False
        with self.engine.begin() as c:
            result = c.execute(self.owners.update().where(
                self.owners.c.key==self.key(owner.scope),self.owners.c.active.is_(True),
                self.owners.c.term==owner.term,self.owners.c.token==token)
                .values(active=False))
            return result.rowcount == 1
