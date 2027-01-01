"""Isolated durable WS lifecycle, never the quote hot path or live broker.

A claim is scoped to market/account, not the trading date or epoch: a new
session cannot overlap an unresolved old owner merely by changing its scope.
Verified stop is required before replacement. No expiry-based takeover, PID
guess, environment inheritance, broker connection, or production DB access.
"""
from hashlib import sha256
from dataclasses import dataclass
from datetime import date
import json
from math import isfinite
from pathlib import Path
import re
from tempfile import gettempdir
import sqlalchemy as sa
from sqlalchemy.dialects import sqlite, postgresql

from .decision_events import Scope
from .decision_payload import _dump, _scope
from .ws_owner import WSOwner, WSPhase


@dataclass(frozen=True)
class _CommittedPriorityPredecessor:
    """In-transaction immediate registry lineage, hint only (not physical auth)."""
    prior:WSOwner
    current:WSOwner
    credential_fingerprint:str
    prior_token:str
    current_token:str
    prior_generation_hash:str


class IsolatedWSLeaseRegistry:
    def __init__(self, engine, *, fixture_clock=None):
        u = engine.url
        local_sqlite = u.get_backend_name() == "sqlite" and (u.database == ":memory:" or
            (u.database and Path(u.database).resolve().is_relative_to(Path(gettempdir()).resolve())))
        local_pg = u.get_backend_name() == "postgresql" and u.host in {"localhost", "127.0.0.1"} and u.database == "cc_v4_isolated"
        if not (local_sqlite or local_pg):
            raise ValueError("isolated WS lease DB only")
        if fixture_clock is not None and not callable(fixture_clock):raise ValueError('fixture clock must be callable')
        self._fixture_clock=fixture_clock
        self.engine = engine
        self.metadata = sa.MetaData()
        self.owners = sa.Table("cc_v4_iso_ws_owner", self.metadata,
            sa.Column("key", sa.String(64), primary_key=True),
            sa.Column("term", sa.BigInteger, nullable=False),
            sa.Column("active", sa.Boolean, nullable=False),
            sa.Column("token", sa.Text, nullable=True),
            sa.Column("credential_fingerprint",sa.String(64),nullable=True))
        self.credentials=sa.Table("cc_v4_iso_ws_credential",self.metadata,
            sa.Column("fingerprint",sa.String(64),primary_key=True),
            sa.Column("token",sa.Text,nullable=True),
            sa.Column("busy_events",sa.BigInteger,nullable=False,server_default="0"),
            sa.Column("busy_until_us",sa.BigInteger,nullable=False,server_default="0"),
            sa.Column("last_fault_token",sa.Text,nullable=True))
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

    @staticmethod
    def _fingerprint(value):
        if not isinstance(value,str) or not re.fullmatch(r"[0-9a-f]{64}",value):
            raise ValueError("opaque credential fingerprint required, never a raw appkey")
        return value

    def acquire(self, owner, *, phase, subscriber_enabled, native_network_allowed,
                verified_owner, _allow_same_owner=True, _credential_fingerprint=None, _priority_capture=None):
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
            if _credential_fingerprint is not None:
                self._fingerprint(_credential_fingerprint)
                # Broker credential is shared across market/account/date scopes.
                # Always lock this row before the scoped owner row.
                c.execute(insert(self.credentials).values(fingerprint=_credential_fingerprint,token=None)
                          .on_conflict_do_nothing(index_elements=["fingerprint"]))
                credential=c.execute(sa.select(self.credentials).where(
                    self.credentials.c.fingerprint==_credential_fingerprint).with_for_update()).mappings().one()
                if credential["token"] is not None or credential["busy_until_us"]>self._now_us(c):
                    return False
            # A write first also serializes competing SQLite writers. In PG
            # the existing owner row is locked before generation history.
            c.execute(insert(self.owners).values(key=key,term=0,active=False,token=None)
                      .on_conflict_do_nothing(index_elements=["key"]))
            row = c.execute(sa.select(self.owners).where(self.owners.c.key==key)
                            .with_for_update()).mappings().one()
            if row["active"]:
                return (_allow_same_owner and row["credential_fingerprint"] is None
                        and row["token"] == token and row["term"] == owner.term)
            if owner.term <= row["term"]:
                return False
            claimed = c.execute(insert(self.generations).values(key=key,generation_key=gen)
                        .on_conflict_do_nothing(index_elements=["key","generation_key"]))
            if claimed.rowcount != 1:
                return False
            if _priority_capture is not None:
                predecessor=self._optional_priority_predecessor(c,owner,row,
                    credential_fingerprint=_credential_fingerprint)
                if predecessor is not None:_priority_capture.append(predecessor)
            c.execute(self.owners.update().where(self.owners.c.key==key)
                      .values(term=owner.term,active=True,token=token,credential_fingerprint=_credential_fingerprint))
            if _credential_fingerprint is not None:
                c.execute(self.credentials.update().where(self.credentials.c.fingerprint==_credential_fingerprint)
                          .values(token=token))
            return True

    def acquire_fresh(self, owner, *, phase, subscriber_enabled, native_network_allowed, verified_owner, credential_fingerprint):
        """Claim a new physical connection; an active identical token is not permission."""
        self._fingerprint(credential_fingerprint)
        return self.acquire(owner,phase=phase,subscriber_enabled=subscriber_enabled,
                            native_network_allowed=native_network_allowed,verified_owner=verified_owner,
                            _allow_same_owner=False,_credential_fingerprint=credential_fingerprint)

    def _optional_priority_predecessor(self,c,owner,row,*,credential_fingerprint):
        """Inspect the actual inactive row under existing acquisition locks.

        No additional authority; uncertainty makes only this optional witness
        absent. Use an always-rolled-back savepoint for the optional indexed
        prior generation check, restoring any existing transaction settings.
        """
        try:
            if (c.dialect.name!="postgresql" or owner.scope.market!="US"
                    or not owner.scope.account.startswith("practice:")
                    or credential_fingerprint is None or row["active"] is not False
                    or type(row["term"]) is not int or row["term"]<1
                    or owner.term!=row["term"]+1
                    or row["credential_fingerprint"]!=credential_fingerprint
                    or not isinstance(row["token"],str) or not row["token"] or len(row["token"])>4096):
                return None
            body=json.loads(row["token"])
            if (type(body) is not dict or set(body)!={"scope","owner_id","generation","term"}
                    or type(body["scope"]) is not list or len(body["scope"])!=4
                    or any(not isinstance(v,str) or not v for v in body["scope"])
                    or type(body["term"]) is not int or body["term"]!=row["term"]
                    or any(not isinstance(body[k],str) or not body[k] for k in ("owner_id","generation"))):
                return None
            market,account,d,epoch=body["scope"]
            day=date.fromisoformat(d)
            if (day.isoformat()!=d or (market,account,epoch)!=(owner.scope.market,owner.scope.account,owner.scope.epoch)
                    or day>=owner.scope.trading_date):
                return None
            prior=WSOwner(Scope(market,account,day,epoch),body["owner_id"],body["generation"],body["term"])
            if self.token(prior)!=row["token"] or prior.generation==owner.generation:return None
            gen=sha256(prior.generation.encode()).hexdigest()
            # No extra lock order. The original successful current-generation
            # insert has already opened this table; plain indexed read only.
            # Local budgets cannot relax tighter existing statement/lock caps.
            with c.begin_nested() as optional:
                c.exec_driver_sql("""SELECT
                    set_config('statement_timeout', (SELECT
                        CASE WHEN setting::int>0 THEN LEAST(setting::int,75) ELSE 75 END
                        FROM pg_settings WHERE name='statement_timeout')::text || 'ms', true),
                    set_config('lock_timeout', (SELECT
                        CASE WHEN setting::int>0 THEN LEAST(setting::int,25) ELSE 25 END
                        FROM pg_settings WHERE name='lock_timeout')::text || 'ms', true)""")
                retained=c.execute(sa.select(self.generations.c.generation_key).where(
                    self.generations.c.key==self.key(owner.scope),self.generations.c.generation_key==gen)).scalar_one_or_none()==gen
                optional.rollback()
            if not retained:return None
            return _CommittedPriorityPredecessor(prior,owner,credential_fingerprint,row["token"],self.token(owner),gen)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,OSError,RuntimeError,sa.exc.SQLAlchemyError):
            return None

    def _acquire_fresh_with_priority_predecessor(self,owner,*,phase,subscriber_enabled,native_network_allowed,
                                                verified_owner,credential_fingerprint):
        """Actual existing acquire, plus optional immediate predecessor after commit."""
        self._fingerprint(credential_fingerprint)
        capture=[]
        ok=self.acquire(owner,phase=phase,subscriber_enabled=subscriber_enabled,
            native_network_allowed=native_network_allowed,verified_owner=verified_owner,
            _allow_same_owner=False,_credential_fingerprint=credential_fingerprint,_priority_capture=capture)
        return ok,capture[0] if ok and len(capture)==1 else None

    def is_current(self, owner, *, credential_fingerprint=None):
        """Read-only exact token check for supervisor lifecycle boundaries."""
        token = self.token(owner)
        if credential_fingerprint is not None:self._fingerprint(credential_fingerprint)
        with self.engine.connect() as c:
            current=c.execute(sa.select(self.owners.c.key).where(
                self.owners.c.key==self.key(owner.scope), self.owners.c.active.is_(True),
                self.owners.c.term==owner.term, self.owners.c.token==token,
                self.owners.c.credential_fingerprint==credential_fingerprint)).scalar_one_or_none() is not None
            if not current or credential_fingerprint is None:return current
            return c.execute(sa.select(self.credentials.c.fingerprint).where(
                self.credentials.c.fingerprint==credential_fingerprint,self.credentials.c.token==token)).scalar_one_or_none() is not None

    def _now_us(self,c):
        # Persist a common isolated DB wall-clock deadline across process restarts.
        # Production clock qualification is a separate integration gate.
        if self._fixture_clock is not None:
            seconds=self._fixture_clock()
        elif c.dialect.name=='postgresql':
            seconds=float(c.execute(sa.text('SELECT EXTRACT(EPOCH FROM clock_timestamp())')).scalar_one())
        else:
            seconds=float(c.execute(sa.text("SELECT (julianday('now') - 2440587.5)*86400.0")).scalar_one())
        if type(seconds) not in (int,float) or not isfinite(seconds) or not 0<=seconds<2**62/1_000_000:
            raise ValueError('valid isolated clock required')
        return int(seconds*1_000_000)

    def mark_appkey_contention(self, owner, *, credential_fingerprint):
        """Fence all scopes for broker-wide anonymous conflict, exactly once per generation."""
        token=self.token(owner);self._fingerprint(credential_fingerprint)
        with self.engine.begin() as c:
            row=c.execute(sa.select(self.credentials).where(self.credentials.c.fingerprint==credential_fingerprint)
                          .with_for_update()).mappings().one_or_none()
            if row is None or row['token']!=token:return False
            if row['last_fault_token']==token:return True
            # Existing KIS WS source default: 60s base, exponential, 300s cap.
            n=min(row['busy_events']+1,6)
            until=max(row['busy_until_us'],self._now_us(c)+min(300,60*2**(n-1))*1_000_000)
            c.execute(self.credentials.update().where(self.credentials.c.fingerprint==credential_fingerprint)
                      .values(busy_events=n,busy_until_us=until,last_fault_token=token))
            return True

    def retire(self, owner, *, verified_disconnect, credential_fingerprint=None):
        token = self.token(owner)
        if type(verified_disconnect) is not bool:
            raise ValueError("explicit stop evidence required")
        if not verified_disconnect:
            return False
        if credential_fingerprint is not None:self._fingerprint(credential_fingerprint)
        with self.engine.begin() as c:
            if credential_fingerprint is not None:
                credential=c.execute(sa.select(self.credentials).where(
                    self.credentials.c.fingerprint==credential_fingerprint).with_for_update()).mappings().one_or_none()
                if credential is None or credential["token"]!=token:return False
            result = c.execute(self.owners.update().where(
                self.owners.c.key==self.key(owner.scope),self.owners.c.active.is_(True),
                self.owners.c.term==owner.term,self.owners.c.token==token,
                self.owners.c.credential_fingerprint==credential_fingerprint)
                .values(active=False))
            if result.rowcount!=1:return False
            if credential_fingerprint is not None:
                c.execute(self.credentials.update().where(self.credentials.c.fingerprint==credential_fingerprint)
                          .values(token=None))
            return True

    def reconnect_admission(self,scope,*,credential_fingerprint):
        """Read-only advisory for a replacement socket, never acquisition."""
        self._fingerprint(credential_fingerprint)
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.owners).where(self.owners.c.key==self.key(scope))).mappings().one_or_none()
            term=0 if row is None else row["term"]
            if row is not None and row["active"]:return "OWNER_ACTIVE",term
            credential=c.execute(sa.select(self.credentials).where(self.credentials.c.fingerprint==credential_fingerprint)).mappings().one_or_none()
            if credential is not None:
                if credential["token"] is not None:return "CREDENTIAL_ACTIVE",term
                if credential["busy_until_us"]>self._now_us(c):return "CREDENTIAL_COOLDOWN",term
            return "RECONNECT_ELIGIBLE",term
