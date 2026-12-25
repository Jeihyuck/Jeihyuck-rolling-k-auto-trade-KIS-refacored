"""Independent durable advisory decision lanes, isolated DB only.

A completed advisory is not an order ACK. Restarted evaluations must still use
separate durable semantic execution claims/reservations to prevent duplicate
orders. No network, broker, production schema, or implicit lease expiration.
"""
from dataclasses import dataclass
from hashlib import sha256
from pathlib import Path
from tempfile import gettempdir
from uuid import uuid4

import sqlalchemy as sa
from .decision_events import Scope,Lane
from .decision_inputs import BoundDecisionInput
from .decision_payload import encode,decode,event_identity


@dataclass(frozen=True)
class DurableDecisionClaim:
    scope: Scope
    lane: Lane
    term: int
    identity: str
    token: str
    item: BoundDecisionInput


class IsolatedDurableDecisionInbox:
    def __init__(self,engine):
        u=engine.url
        sqlite=u.get_backend_name()=="sqlite" and (u.database==":memory:" or (u.database and Path(u.database).resolve().is_relative_to(Path(gettempdir()).resolve())))
        pg=u.get_backend_name()=="postgresql" and u.host in {"127.0.0.1","localhost"} and u.database=="cc_v4_isolated"
        if not (sqlite or pg):raise ValueError("isolated decision DB only")
        self.engine=engine;self.metadata=sa.MetaData()
        self.lanes=sa.Table("cc_v4_iso_decision_lane",self.metadata,
          sa.Column("key",sa.String(64),primary_key=True),
          sa.Column("term",sa.Integer,nullable=False),sa.Column("capacity",sa.Integer,nullable=False),
          sa.CheckConstraint("term>=1 AND capacity>=1"))
        self.events=sa.Table("cc_v4_iso_decision_event",self.metadata,
          sa.Column("id",sa.Integer,primary_key=True,autoincrement=True),
          sa.Column("lane_key",sa.String(64),sa.ForeignKey(self.lanes.c.key),nullable=False),
          sa.Column("identity",sa.String(64),nullable=False,unique=True),
          sa.Column("payload",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False),
          sa.Column("state",sa.String,nullable=False),
          sa.Column("token",sa.String),sa.Column("term",sa.Integer),
          sa.Index("cc_v4_iso_decision_pending","lane_key","state","id"))
    @staticmethod
    def key(scope,lane):
        if not isinstance(scope,Scope) or not isinstance(lane,Lane):raise ValueError("scope and lane required")
        # Length delimiters avoid account/epoch separator aliasing.
        fields=(scope.market,scope.account,scope.trading_date.isoformat(),scope.epoch,lane.value)
        return sha256("".join(f"{len(x)}:{x}" for x in fields).encode()).hexdigest()
    def _lock(self,c,key):
        query=self.lanes.c.key==key
        if c.dialect.name=="sqlite":
            c.execute(self.lanes.update().where(query).values(term=self.lanes.c.term))
        return c.execute(sa.select(self.lanes).where(query).with_for_update()).mappings().one_or_none()
    def initialize(self,scope,lane,*,capacity,term):
        if type(capacity) is not int or capacity<1 or type(term) is not int or term<1:raise ValueError("positive capacity and term required")
        with self.engine.begin() as c:
            c.execute(self.lanes.insert().values(key=self.key(scope,lane),capacity=capacity,term=term))
    def offer(self,item):
        if not isinstance(item,BoundDecisionInput):raise ValueError("bound input required")
        k=self.key(item.event.scope,item.lane);identity=event_identity(item);p,digest=encode(item)
        with self.engine.begin() as c:
            row=self._lock(c,k)
            if row is None:return "LANE_UNPROVEN"
            old=c.execute(sa.select(self.events.c.digest,self.events.c.payload).where(self.events.c.identity==identity)).one_or_none()
            if old is not None:return "DUPLICATE" if old.digest==digest and old.payload==p else "IDENTITY_CONFLICT"
            count=c.execute(sa.select(sa.func.count()).where(self.events.c.lane_key==k,self.events.c.state.in_(("PENDING","CLAIMED")))).scalar_one()
            if count>=row["capacity"]:return "BACKPRESSURE"
            c.execute(self.events.insert().values(lane_key=k,identity=identity,payload=p,digest=digest,state="PENDING"))
            return "QUEUED"
    def offer_completed_entries(self,items):
        """Admit an already available entry batch with one lane lock.

        This is not a batching timer: producers must not wait for more inputs,
        and protection quotes continue to use immediate offer(). The results,
        FIFO position, conflict detection and capacity rules match sequential
        offers under one transaction. No authority or policy is changed.
        """
        if not isinstance(items,(tuple,list)) or len(items)>30:
            raise ValueError("bounded entry batch required")
        if not items:return ()
        if any(not isinstance(i,BoundDecisionInput) or i.lane is not Lane.ENTRY for i in items):
            raise ValueError("entry batch only")
        scope=items[0].event.scope
        if any(i.event.scope!=scope for i in items):
            raise ValueError("one entry scope required")
        encoded=[(event_identity(i),*encode(i)) for i in items]
        if sum(len(p) for _,p,_ in encoded)>2_000_000:
            raise ValueError("entry batch payload too large")
        k=self.key(scope,Lane.ENTRY)
        with self.engine.begin() as c:
            owner=self._lock(c,k)
            if owner is None:return ("LANE_UNPROVEN",)*len(encoded)
            old={r.identity:(r.payload,r.digest) for r in c.execute(sa.select(
                self.events.c.identity,self.events.c.payload,self.events.c.digest
            ).where(self.events.c.identity.in_({i for i,_,_ in encoded})))}
            count=c.execute(sa.select(sa.func.count()).where(
                self.events.c.lane_key==k,self.events.c.state.in_(("PENDING","CLAIMED"))
            )).scalar_one()
            admitted=[];results=[]
            for identity,p,digest in encoded:
                if identity in old:
                    results.append("DUPLICATE" if old[identity]==(p,digest) else "IDENTITY_CONFLICT")
                elif count>=owner["capacity"]:
                    results.append("BACKPRESSURE")
                else:
                    old[identity]=(p,digest);count+=1
                    admitted.append(dict(lane_key=k,identity=identity,payload=p,digest=digest,state="PENDING"))
                    results.append("QUEUED")
            if admitted:c.execute(self.events.insert(),admitted)
            return tuple(results)
    def claim_next(self,scope,lane,*,term):
        k=self.key(scope,lane)
        if type(term) is not int:return None
        with self.engine.begin() as c:
            owner=self._lock(c,k)
            if owner is None or owner["term"]!=term:return None
            if c.execute(sa.select(self.events.c.id).where(self.events.c.lane_key==k,self.events.c.state=="CLAIMED").limit(1)).first() is not None:return None
            row=c.execute(sa.select(self.events).where(self.events.c.lane_key==k,self.events.c.state=="PENDING").order_by(self.events.c.id).limit(1)).mappings().one_or_none()
            if row is None:return None
            item=decode(row["payload"],row["digest"])
            if item.event.scope!=scope or item.lane is not lane or event_identity(item)!=row["identity"]:raise ValueError("journal scope/identity mismatch")
            token=uuid4().hex
            c.execute(self.events.update().where(self.events.c.id==row["id"]).values(state="CLAIMED",token=token,term=term))
            return DurableDecisionClaim(scope,lane,term,row["identity"],token,item)
    def finish(self,claim,*,retry=False):
        if not isinstance(claim,DurableDecisionClaim) or type(retry) is not bool:return False
        k=self.key(claim.scope,claim.lane)
        with self.engine.begin() as c:
            owner=self._lock(c,k)
            if owner is None or owner["term"]!=claim.term:return False
            p,digest=encode(claim.item)
            result=c.execute(self.events.update().where(self.events.c.lane_key==k,
                self.events.c.identity==claim.identity,self.events.c.token==claim.token,
                self.events.c.term==claim.term,self.events.c.state=="CLAIMED",
                self.events.c.digest==digest,self.events.c.payload==p).values(
                state="PENDING" if retry else "DONE",token=None,term=None))
            return result.rowcount==1
    def takeover(self,scope,lane,*,prior_term,new_term,isolated_owner_stopped):
        # This explicit input is *not* real process ownership proof. Production
        # takeover needs the real writer/worker authority contract separately.
        if isolated_owner_stopped is not True or type(prior_term) is not int or type(new_term) is not int or new_term<=prior_term:return False
        k=self.key(scope,lane)
        with self.engine.begin() as c:
            row=self._lock(c,k)
            if row is None or row["term"]!=prior_term:return False
            c.execute(self.lanes.update().where(self.lanes.c.key==k).values(term=new_term))
            c.execute(self.events.update().where(self.events.c.lane_key==k,self.events.c.state=="CLAIMED").values(state="PENDING",token=None,term=None))
            return True
