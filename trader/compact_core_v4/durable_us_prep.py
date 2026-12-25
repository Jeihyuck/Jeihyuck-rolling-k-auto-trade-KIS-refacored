"""Immutable per-session PREP journal, temporary SQLite / isolated loopback PG only."""
from pathlib import Path
from tempfile import gettempdir
from hashlib import sha256
import sqlalchemy as sa
from sqlalchemy.dialects import sqlite, postgresql
from .decision_events import Scope
from .decision_payload import _dump,_scope
from .us_prep_freeze import FrozenUSPrep,restore_us_prep


class IsolatedUSPrepJournal:
    def __init__(self,engine):
        u=engine.url
        local_sqlite=u.get_backend_name()=="sqlite" and (u.database==":memory:" or
            (u.database and Path(u.database).resolve().is_relative_to(Path(gettempdir()).resolve())))
        local_pg=u.get_backend_name()=="postgresql" and u.host in {"localhost","127.0.0.1"} and u.database=="cc_v4_isolated"
        if not (local_sqlite or local_pg):
            raise ValueError("isolated PREP DB only")
        self.engine=engine
        self.metadata=sa.MetaData()
        self.snapshots=sa.Table("cc_v4_iso_us_prep_snapshot",self.metadata,
            sa.Column("key",sa.String(64),primary_key=True),
            sa.Column("payload",sa.Text,nullable=False),
            sa.Column("digest",sa.String(64),nullable=False))

    @staticmethod
    def key(scope):
        if not isinstance(scope,Scope) or scope.market!="US":
            raise ValueError("US scope required")
        return sha256(_dump(_scope(scope)).encode()).hexdigest()

    def freeze(self,snapshot,**expected):
        if not isinstance(snapshot,FrozenUSPrep):
            raise ValueError("frozen PREP required")
        verified=restore_us_prep(snapshot.payload,**expected)
        if verified!=snapshot:
            raise ValueError("PREP snapshot mismatch")
        key=self.key(expected["expected_scope"])
        with self.engine.begin() as c:
            insert=sqlite.insert if c.dialect.name=="sqlite" else postgresql.insert
            q=insert(self.snapshots).values(key=key,payload=snapshot.payload,digest=snapshot.digest)
            result=c.execute(q.on_conflict_do_nothing(index_elements=["key"]))
            if result.rowcount==1:
                return "FROZEN"
            old=c.execute(sa.select(self.snapshots).where(self.snapshots.c.key==key)).mappings().one()
            return "DUPLICATE" if old["payload"]==snapshot.payload and old["digest"]==snapshot.digest else "PREP_SCOPE_CONFLICT"

    def restore(self,**expected):
        key=self.key(expected["expected_scope"])
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.snapshots).where(self.snapshots.c.key==key)).mappings().one_or_none()
        if row is None or row["digest"]!=expected["expected_digest"]:
            raise ValueError("PREP journal missing or commitment mismatch")
        return restore_us_prep(row["payload"],**expected)
