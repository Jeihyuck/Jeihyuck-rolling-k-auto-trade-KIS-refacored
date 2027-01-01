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
from .decision_events import Scope,Lane,DecisionWorkset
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


@dataclass(frozen=True)
class BusyUSEntryAdvisory:
    """Exact current active advisory or an explicitly corrupt projection."""
    claim: DurableDecisionClaim | None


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
          sa.Column("symbol_capacity",sa.Integer),
          # Advisory fairness only. Preserved over retry/restart/takeover,
          # never part of the economic writer or position ownership proof.
          sa.Column("last_claimed_symbol",sa.String),
          sa.CheckConstraint("term>=1 AND capacity>=1"),
          sa.CheckConstraint("symbol_capacity IS NULL OR symbol_capacity>=1"))
        self.symbols=sa.Table("cc_v4_iso_decision_symbol",self.metadata,
          sa.Column("lane_key",sa.String(64),sa.ForeignKey(self.lanes.c.key),primary_key=True),
          sa.Column("symbol",sa.String,primary_key=True))
        self.events=sa.Table("cc_v4_iso_decision_event",self.metadata,
          sa.Column("id",sa.Integer,primary_key=True,autoincrement=True),
          sa.Column("lane_key",sa.String(64),sa.ForeignKey(self.lanes.c.key),nullable=False),
          sa.Column("identity",sa.String(64),nullable=False,unique=True),
          sa.Column("symbol",sa.String,nullable=False),
          sa.Column("payload",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False),
          sa.Column("state",sa.String,nullable=False),
          sa.Column("token",sa.String),sa.Column("term",sa.Integer),
          sa.Column("no_order_reason",sa.String(120)),
          # Optional exact canonical US PB1 HOLD witness; a lower-level fixture
          # NO_ORDER alone does not satisfy the prepared BUY coverage gate.
          sa.Column("coverage_proof",sa.JSON),sa.Column("coverage_digest",sa.String(64)),
          # Claim start is not a completed protection evaluation. Preserve
          # the fact across retry/takeover; never count it as new HOLD proof.
          sa.Column("us_protection_started",sa.Boolean,nullable=False,server_default=sa.false()),
          # One independent hard-stop scheduling slot per PB1 symbol. The
          # marker grants no order authority; old regular quotes are retained.
          sa.Column("urgent_hard",sa.Boolean,nullable=False,server_default=sa.false()),
          sa.Index("cc_v4_iso_decision_pending","lane_key","state","id"))
        sa.Index("cc_v4_iso_symbol_pending",self.events.c.lane_key,self.events.c.symbol,self.events.c.state)
        sa.Index("cc_v4_iso_recent_symbol_proof",self.events.c.lane_key,self.events.c.symbol,self.events.c.state,self.events.c.id)
        claimed=self.events.c.state=="CLAIMED"
        sa.Index("cc_v4_iso_one_claim_per_symbol",self.events.c.lane_key,self.events.c.symbol,
                 unique=True,sqlite_where=claimed,postgresql_where=claimed)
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
    def initialize_pb1_symbols(self,workset,*,capacity_per_symbol,term):
        """Freeze advisory capacity for a verified-input *isolated* workset.

        Each member retains its own capacity; a busy member cannot consume
        another member's slots. No event is discarded or coalesced. A producer
        must retain and retry backpressured events in source order; its durable
        upstream replay and changing holdings are separate runtime contracts.
        """
        if not isinstance(workset,DecisionWorkset) or not workset.pb1_holdings:
            raise ValueError("nonempty PB1 workset required")
        if type(capacity_per_symbol) is not int or capacity_per_symbol<1 or type(term) is not int or term<1:
            raise ValueError("positive capacity and term required")
        k=self.key(workset.scope,Lane.PB1_PROTECTION)
        capacity=capacity_per_symbol*len(workset.pb1_holdings)
        if capacity>2_147_483_647:raise ValueError("capacity exceeds DB integer")
        with self.engine.begin() as c:
            c.execute(self.lanes.insert().values(key=k,term=term,capacity=capacity,symbol_capacity=capacity_per_symbol))
            c.execute(self.symbols.insert(),[dict(lane_key=k,symbol=s) for s in sorted(workset.pb1_holdings)])
    def offer(self,item):
        if not isinstance(item,BoundDecisionInput):raise ValueError("bound input required")
        k=self.key(item.event.scope,item.lane);identity=event_identity(item);p,digest=encode(item)
        route=getattr(self,"_closed_member_native_route",None)
        sampled=route.sample(item) if route is not None else None
        with self.engine.begin() as c:
            row=self._lock(c,k)
            if row is None:return "LANE_UNPROVEN"
            pending=sa.select(sa.func.count()).where(self.events.c.lane_key==k,self.events.c.state.in_(("PENDING","CLAIMED")),
                self.events.c.urgent_hard.is_(False))
            if row["symbol_capacity"] is not None:
                # Only after acquiring the lane lock, combine immutable replay
                # and indexed quota proofs in one statement. The anchor keeps
                # a row for new identities; CASE avoids quota scans on replay.
                old=sa.select(self.events.c.identity,self.events.c.digest,
                    self.events.c.payload,self.events.c.symbol).where(
                    self.events.c.identity==identity).subquery()
                fresh=old.c.identity.is_(None)
                anchor=sa.select(sa.literal(1).label("one")).subquery()
                member=sa.exists(sa.select(self.symbols.c.symbol).where(
                    self.symbols.c.lane_key==k,self.symbols.c.symbol==item.event.symbol))
                proof=c.execute(sa.select(
                    old.c.identity,old.c.digest,old.c.payload,old.c.symbol,
                    sa.case((fresh,member),else_=False).label("member"),
                    sa.case((fresh,pending.where(self.events.c.symbol==item.event.symbol).scalar_subquery()),else_=0).label("symbol_count"),
                    sa.case((fresh,pending.scalar_subquery()),else_=0).label("lane_count"),
                ).select_from(anchor.outerjoin(old,sa.true()))).one()
                if proof.identity is not None:
                    return "DUPLICATE" if proof.digest==digest and proof.payload==p and proof.symbol==item.event.symbol else "IDENTITY_CONFLICT"
                if item.lane is not Lane.PB1_PROTECTION:raise ValueError("symbol capacity on wrong lane")
                if not proof.member:return "SYMBOL_UNPROVEN"
                if proof.symbol_count>=row["symbol_capacity"]:return "SYMBOL_BACKPRESSURE"
                count=proof.lane_count
            else:
                old=c.execute(sa.select(self.events.c.digest,self.events.c.payload,self.events.c.symbol).where(self.events.c.identity==identity)).one_or_none()
                if old is not None:return "DUPLICATE" if old.digest==digest and old.payload==p and old.symbol==item.event.symbol else "IDENTITY_CONFLICT"
                count=c.execute(pending).scalar_one()
            if count>=row["capacity"]:return "BACKPRESSURE"
            if route is not None:
                from .us_closed_member_native_route import ClosedMemberNativeRoute,NORMAL
                if type(route) is not ClosedMemberNativeRoute:raise ValueError("exact closed route required")
                result=route.check(c,self,item,row,sampled)
                if result!=NORMAL:return result
            c.execute(self.events.insert().values(lane_key=k,identity=identity,symbol=item.event.symbol,payload=p,digest=digest,state="PENDING"))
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
        encoded=[(event_identity(i),i.event.symbol,*encode(i)) for i in items]
        if sum(len(p) for _,_,p,_ in encoded)>2_000_000:
            raise ValueError("entry batch payload too large")
        k=self.key(scope,Lane.ENTRY)
        with self.engine.begin() as c:
            owner=self._lock(c,k)
            if owner is None:return ("LANE_UNPROVEN",)*len(encoded)
            old={r.identity:(r.symbol,r.payload,r.digest) for r in c.execute(sa.select(
                self.events.c.identity,self.events.c.symbol,self.events.c.payload,self.events.c.digest
            ).where(self.events.c.identity.in_({i for i,_,_,_ in encoded})))}
            count=c.execute(sa.select(sa.func.count()).where(
                self.events.c.lane_key==k,self.events.c.state.in_(("PENDING","CLAIMED"))
            )).scalar_one()
            admitted=[];results=[]
            for identity,symbol,p,digest in encoded:
                if identity in old:
                    results.append("DUPLICATE" if old[identity]==(symbol,p,digest) else "IDENTITY_CONFLICT")
                elif count>=owner["capacity"]:
                    results.append("BACKPRESSURE")
                else:
                    old[identity]=(symbol,p,digest);count+=1
                    admitted.append(dict(lane_key=k,identity=identity,symbol=symbol,payload=p,digest=digest,state="PENDING"))
                    results.append("QUEUED")
            if admitted:c.execute(self.events.insert(),admitted)
            return tuple(results)
    def claim_next(self,scope,lane,*,term):
        return self._claim(scope,lane,term=term,per_symbol=False)
    def claim_next_us_entry(self,scope,*,term):
        """Runtime-only busy observation, same lane query/lock as FIFO claim."""
        if not isinstance(scope,Scope) or scope.market!="US":return None
        return self._claim(scope,Lane.ENTRY,term=term,per_symbol=False,report_busy_entry=True)

    def claim_next_pb1_symbol(self,scope,*,term,allowed_symbols=None):
        """Allow different PB1 symbols to progress while one needs recovery.

        Exactly one active claim per symbol. Rotate among available symbols
        after each successful ordinary claim (including returned retries);
        preserve same-symbol FIFO and existing verified urgent priority.
        A lane takeover fences every earlier claim. This only
        releases advisory work, never the account order writer or custody gate.
        Existing isolated DBs need a freshly created test schema; no deployment.
        """
        if allowed_symbols is not None and (scope.market!="US" or not isinstance(allowed_symbols,frozenset)
                or any(not isinstance(x,str) or not x for x in allowed_symbols)):
            raise ValueError("exact current US advisory roster required")
        return self._claim(scope,Lane.PB1_PROTECTION,term=term,per_symbol=True,allowed_symbols=allowed_symbols)
    def claim_us_urgent_hard_stop(self,item,*,term,holdings,position,evidence,max_quote_age,native_price_field,
                                  gate,native_fence,outcomes):
        """Priority claim of a newer, verified hard-stop quote, not an order.

        A stalled earlier *advisory* can return to PENDING while the new hard
        stop is evaluated. Preserve every prior event/payload, the same-symbol
        one-claim invariant and all economic reservations. A single dedicated
        emergency slot cannot consume ordinary symbol or other-symbol capacity.
        The runtime and gateway still revalidate before reservation and send.
        """
        from .us_hard_stop_protection import evaluate_us_hard_stop
        from .us_session_gate import IsolatedUSSessionGate
        from .native_quote_generation_fence import NativeQuoteGenerationFence
        if (not isinstance(item,BoundDecisionInput) or item.lane is not Lane.PB1_PROTECTION or item.event.scope.market!="US"
                or item.event.symbol=="TQQQ" or type(term) is not int
                or not isinstance(gate,IsolatedUSSessionGate) or type(native_fence) is not NativeQuoteGenerationFence
                or outcomes.metadata is not self.metadata):
            return None
        e=item.event
        def eligible():
            if not gate.allows_item(item) or not native_fence.current(e):return False
            try:return evaluate_us_hard_stop(item,holdings=holdings,position=position,evidence=evidence,
                now=gate.clock(),max_quote_age=max_quote_age,native_price_field=native_price_field).sell_qty>0
            except (ValueError,TypeError,ArithmeticError,KeyError,AttributeError):return False
        return self._claim_verified_urgent_hard(item,term=term,outcomes=outcomes,eligible=eligible)

    def claim_kr_urgent_hard_stop(self,item,*,term,holdings,position,native_tick_id,native_price_field,
                                  max_quote_age,verified_quote_owner,verified_native_policy,order_type,
                                  gate,native_fence,outcomes):
        """KR's own frozen 6%/tighter stop only; no soft-tick policy change."""
        from .kr_pb1_native_proposal import propose_pb1_protection
        from .kr_session_gate import IsolatedKRSessionGate
        from .native_quote_generation_fence import NativeQuoteGenerationFence
        if (not isinstance(item,BoundDecisionInput) or item.lane is not Lane.PB1_PROTECTION or item.event.scope.market!="KR"
                or item.event.symbol=="122630" or type(term) is not int
                or not isinstance(gate,IsolatedKRSessionGate) or type(native_fence) is not NativeQuoteGenerationFence
                or outcomes.metadata is not self.metadata):
            return None
        def eligible():
            if not gate.allows_item(item) or not native_fence.current(item.event):return False
            try:
                result=propose_pb1_protection(item,holdings=holdings,position=position,contract=None,stage_states={},
                    native_tick_id=native_tick_id,native_mark=float(getattr(item.quote,native_price_field)),
                    native_price_field=native_price_field,now=gate.clock(),max_quote_age=max_quote_age,
                    verified_quote_owner=verified_quote_owner,verified_native_policy=verified_native_policy,
                    verified_stage_state=False,unresolved_sell=False,other_safety_exit=False,order_type=order_type)
                return result.proof is not None and result.proof.reason=="EXIT_HARD_STOP" and result.proof.qty>0
            except (ValueError,TypeError,ArithmeticError,KeyError,AttributeError):return False
        return self._claim_verified_urgent_hard(item,term=term,outcomes=outcomes,eligible=eligible)

    def _claim_verified_urgent_hard(self,item,*,term,outcomes,eligible):
        scope=item.event.scope;e=item.event;k=self.key(scope,item.lane);ident=event_identity(item);payload,digest=encode(item)
        if not eligible():return None
        route=getattr(self,"_closed_member_native_route",None) if scope.market=="US" else None
        sampled=route.sample(item) if route is not None else None
        with self.engine.begin() as db:
            owner=self._lock(db,k)
            if (owner is None or owner["term"]!=term or owner["symbol_capacity"] is None
                    or not eligible()):return None
            if not db.execute(sa.select(self.symbols.c.symbol).where(self.symbols.c.lane_key==k,
                self.symbols.c.symbol==e.symbol)).first():return None
            table=self.events
            original=db.execute(sa.select(table).where(table.c.identity==ident)).mappings().one_or_none()
            if original is not None and (original["lane_key"]!=k or original["symbol"]!=e.symbol
                or original["state"]!="PENDING" or original["digest"]!=digest or original["payload"]!=payload):return None
            if route is not None and original is None:
                from .us_closed_member_native_route import ClosedMemberNativeRoute,NORMAL
                if type(route) is not ClosedMemberNativeRoute:raise ValueError("exact closed route required")
                if route.check(db,self,item,owner,sampled)!=NORMAL:return None
            active_query=sa.select(table).where(table.c.lane_key==k,table.c.symbol==e.symbol,
                table.c.state.in_(("PENDING","CLAIMED"))).limit(owner["symbol_capacity"]+2)
            # A KR threshold HOLD may now finish without the lane lock.
            # Lock only this urgent symbol's current advisory rows before
            # inspecting/requeueing them. HOLD does not acquire the lane
            # while holding its exact event, so there is no reverse lock.
            if scope.market=="KR" and db.dialect.name=="postgresql":
                active_query=active_query.with_for_update(of=table)
            active=db.execute(active_query).mappings().all()
            if len(active)>owner["symbol_capacity"]+1:return None
            prior_claim=None
            for row in active:
                if row["identity"]==ident:continue
                old=self._verified_row(row,scope,item.lane)
                oe=old.event
                # Never supersede another urgent claim, newer input, or a
                # different/native-disconnected source whose ordering is unknown.
                if (row["urgent_hard"] or oe.source_id!=e.source_id or oe.generation!=e.generation
                        or oe.sequence>=e.sequence or oe.source_at>e.source_at or oe.observed_at>e.observed_at):
                    return None
                if row["state"]=="CLAIMED":
                    if prior_claim is not None or row["term"]!=term:return None
                    if db.execute(sa.select(outcomes.c.identity).where(outcomes.c.identity==row["identity"])).first():return None
                    prior_claim=row
            if not eligible():return None
            if prior_claim is not None:
                if db.execute(table.update().where(table.c.id==prior_claim["id"],table.c.state=="CLAIMED",
                    table.c.term==term,table.c.token==prior_claim["token"]).values(state="PENDING",token=None,term=None)).rowcount!=1:
                    raise RuntimeError("prior advisory changed under lane lock")
            token=uuid4().hex
            if original is None:
                db.execute(table.insert().values(lane_key=k,identity=ident,symbol=e.symbol,payload=payload,
                    digest=digest,state="CLAIMED",term=term,token=token,urgent_hard=True,
                    us_protection_started=scope.market=="US"))
            else:
                if db.execute(table.update().where(table.c.id==original["id"],table.c.state=="PENDING").values(
                    state="CLAIMED",term=term,token=token,urgent_hard=True,us_protection_started=scope.market=="US")).rowcount!=1:
                    raise RuntimeError("urgent advisory changed under lane lock")
            if not eligible():raise ValueError("urgent native quote no longer current")
            return DurableDecisionClaim(scope,item.lane,term,ident,token,item)

    def _claim(self,scope,lane,*,term,per_symbol,allowed_symbols=None,report_busy_entry=False):
        k=self.key(scope,lane)
        if type(term) is not int:return None
        with self.engine.begin() as c:
            owner=self._lock(c,k)
            if owner is None or owner["term"]!=term:return None
            q=sa.select(self.events).where(self.events.c.lane_key==k,self.events.c.state=="PENDING")
            if allowed_symbols is not None:
                q=q.where(self.events.c.symbol.in_(allowed_symbols))
            if per_symbol:
                # Validate the claimed projection before using it as a fence.
                # The active set is bounded by lane capacity, never DONE history.
                claimed=c.execute(sa.select(self.events).where(self.events.c.lane_key==k,
                    self.events.c.state=="CLAIMED")).mappings().all()
                active=set()
                for r in claimed:
                    prior=self._verified_row(r,scope,lane)
                    if prior.event.symbol in active or r["term"]!=term:
                        raise ValueError("claimed symbol/term conflict")
                    active.add(prior.event.symbol)
                if active:q=q.where(self.events.c.symbol.not_in(active))
            elif report_busy_entry:
                active=c.execute(sa.select(self.events).where(self.events.c.lane_key==k,
                    self.events.c.state=="CLAIMED").limit(2)).mappings().all()
                if active:
                    if len(active)!=1:return BusyUSEntryAdvisory(None)
                    r=active[0]
                    try:item=self._verified_row(r,scope,lane)
                    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):
                        return BusyUSEntryAdvisory(None)
                    if r["term"]!=term or not isinstance(r["token"],str) or not r["token"]:
                        return BusyUSEntryAdvisory(None)
                    return BusyUSEntryAdvisory(DurableDecisionClaim(scope,lane,term,r["identity"],r["token"],item))
            elif c.execute(sa.select(self.events.c.id).where(self.events.c.lane_key==k,self.events.c.state=="CLAIMED").limit(1)).first() is not None:return None
            order=[self.events.c.urgent_hard.desc()]
            cursor=owner["last_claimed_symbol"]
            if per_symbol and cursor is not None:
                # One bounded round across symbols, even if a prior worker
                # returns its claim to PENDING continuously. Within a symbol,
                # retain the existing urgent/FIFO order. No rows dropped.
                order.extend((sa.case((self.events.c.symbol>cursor,0),else_=1),self.events.c.symbol))
            order.append(self.events.c.id)
            row=c.execute(q.order_by(*order).limit(1)).mappings().one_or_none()
            if row is None:return None
            item=self._verified_row(row,scope,lane)
            token=uuid4().hex
            values=dict(state="CLAIMED",token=token,term=term)
            if scope.market=="US" and lane is Lane.PB1_PROTECTION:
                values["us_protection_started"]=True
            claim=self.events.update().where(self.events.c.id==row["id"],
                self.events.c.state=="PENDING").values(**values)
            cursor_changed=per_symbol and cursor!=item.event.symbol
            if cursor_changed and c.dialect.name=="postgresql":
                # Same account-independent lane lock and transaction; the
                # PostgreSQL modifying CTE returns the exact claimed row. No
                # second network round trip for an ordinary changed cursor.
                # Failure of either write rolls both back.
                claimed=claim.returning(self.events.c.id).cte("claimed_advisory")
                advanced=c.execute(self.lanes.update().where(self.lanes.c.key==k,self.lanes.c.term==term,
                    sa.exists(sa.select(claimed.c.id))).values(last_claimed_symbol=item.event.symbol)
                    .returning(self.lanes.c.key)).scalar_one_or_none()
                if advanced!=k:raise RuntimeError("advisory claim/cursor changed under lane lock")
            else:
                if c.execute(claim).rowcount!=1:
                    raise RuntimeError("advisory claim changed under lane lock")
                if cursor_changed:
                    # SQLite has no modifying CTE. Same atomic transaction.
                    advanced=c.execute(self.lanes.update().where(self.lanes.c.key==k,self.lanes.c.term==term)
                        .values(last_claimed_symbol=item.event.symbol))
                    if advanced.rowcount!=1:raise RuntimeError("advisory cursor changed under lane lock")
            return DurableDecisionClaim(scope,lane,term,row["identity"],token,item)
    @staticmethod
    def _verified_row(row,scope,lane):
        item=decode(row["payload"],row["digest"])
        if (item.event.scope!=scope or item.lane is not lane
                or event_identity(item)!=row["identity"] or item.event.symbol!=row["symbol"]):
            raise ValueError("journal scope/identity/symbol mismatch")
        return item
    def finish(self,claim,*,retry=False):
        if not isinstance(claim,DurableDecisionClaim) or type(retry) is not bool:return False
        k=self.key(claim.scope,claim.lane)
        with self.engine.begin() as c:
            owner=self._lock(c,k)
            if owner is None or owner["term"]!=claim.term:return False
            p,digest=encode(claim.item)
            result=c.execute(self.events.update().where(self.events.c.lane_key==k,
                self.events.c.identity==claim.identity,self.events.c.symbol==claim.item.event.symbol,self.events.c.token==claim.token,
                self.events.c.term==claim.term,self.events.c.state=="CLAIMED",
                self.events.c.digest==digest,self.events.c.payload==p).values(
                state="PENDING" if retry else "DONE",token=None,term=None))
            return result.rowcount==1
    def finish_kr_protection_no_order(self,claim,reason):
        """Record an evaluated KR price event with no linked order.

        An independent later price may trigger a stop despite this event's
        missing TP stage evidence. This never clears a native reservation.
        """
        if (not isinstance(claim,DurableDecisionClaim) or claim.scope.market!="KR"
                or claim.lane not in (Lane.PB1_PROTECTION,Lane.INFINITE_PROTECTION)
                or claim.lane is Lane.INFINITE_PROTECTION and claim.item.event.symbol!="122630"
                or not isinstance(reason,str) or not 0<len(reason)<=120):return False
        return self._finish_protection_no_order(claim,reason)

    def finish_us_pb1_hold(self,claim,reason):
        """Retire only the exact evaluated US PB1 advisory, never an order."""
        if (not isinstance(claim,DurableDecisionClaim) or claim.scope.market!="US"
                or claim.lane is not Lane.PB1_PROTECTION or claim.item.event.symbol=="TQQQ"
                or reason not in ("US_NATIVE_PROTECTION_HOLD","US_NATIVE_PROTECTION_ONE_SHARE")):return False
        return self._finish_protection_no_order(claim,reason)

    def _finish_protection_no_order(self,claim,reason):
        k=self.key(claim.scope,claim.lane);p,digest=encode(claim.item)
        with self.engine.begin() as c:
            owner=self._lock(c,k)
            if owner is None or owner["term"]!=claim.term:return False
            result=c.execute(self.events.update().where(self.events.c.lane_key==k,
                self.events.c.identity==claim.identity,self.events.c.symbol==claim.item.event.symbol,
                self.events.c.token==claim.token,self.events.c.term==claim.term,self.events.c.state=="CLAIMED",
                self.events.c.digest==digest,self.events.c.payload==p).values(
                state="NO_ORDER",no_order_reason=reason,token=None,term=None))
            return result.rowcount==1

    @staticmethod
    def us_pb1_term_guard(c,key,*,shared):
        """Serialize only coverage reads vs term takeover, not quote lanes.

        The prepared BUY already holds the account writer. A PG try-lock
        never waits behind takeover/claim; SQLite already serializes writers.
        No lane lock is held by this added guard. A failed takeover can retry.
        """
        if c.dialect.name=="sqlite":return True
        if c.dialect.name!="postgresql":return False
        k=int.from_bytes(sha256(("CC_V4_US_PB1_TERM:"+key).encode()).digest()[:8],"big",signed=True)
        fn=sa.func.pg_try_advisory_xact_lock_shared if shared else sa.func.pg_try_advisory_xact_lock
        return c.execute(sa.select(fn(sa.literal(k,type_=sa.BigInteger)))).scalar_one() is True

    @staticmethod
    def kr_pb1_term_guard(c,key,*,shared):
        """Fence optional KR native HOLD reads against term takeover only."""
        if c.dialect.name=="sqlite":return True
        if c.dialect.name!="postgresql":return False
        k=int.from_bytes(sha256(("CC_V4_KR_PB1_TERM:"+key).encode()).digest()[:8],"big",signed=True)
        fn=sa.func.pg_try_advisory_xact_lock_shared if shared else sa.func.pg_try_advisory_xact_lock
        return c.execute(sa.select(fn(sa.literal(k,type_=sa.BigInteger)))).scalar_one() is True

    def takeover(self,scope,lane,*,prior_term,new_term,isolated_owner_stopped):
        # This explicit input is *not* real process ownership proof. Production
        # takeover needs the real writer/worker authority contract separately.
        if isolated_owner_stopped is not True or type(prior_term) is not int or type(new_term) is not int or new_term<=prior_term:return False
        k=self.key(scope,lane)
        with self.engine.begin() as c:
            if scope.market=="US" and lane is Lane.PB1_PROTECTION and not self.us_pb1_term_guard(c,k,shared=False):return False
            if scope.market=="KR" and lane is Lane.PB1_PROTECTION and not self.kr_pb1_term_guard(c,k,shared=False):return False
            row=self._lock(c,k)
            if row is None or row["term"]!=prior_term:return False
            c.execute(self.lanes.update().where(self.lanes.c.key==k).values(term=new_term))
            c.execute(self.events.update().where(self.events.c.lane_key==k,self.events.c.state=="CLAIMED").values(state="PENDING",token=None,term=None))
            return True

    def expire_prior_us_session(self, claim, gate):
        """Preserve exact old AM advisory without transferring order authority.

        Only the current claim owner may retire it. Reservation handoff is
        atomic with DONE, so a still-CLAIMED row has not linked any order.
        This never expires an actual order or clears a custody reservation.
        """
        from .us_session_gate import IsolatedUSSessionGate
        if not isinstance(gate,IsolatedUSSessionGate):return False
        return self._expire_prior_session(claim,gate)

    def expire_prior_kr_session(self,claim,gate):
        from .kr_session_gate import IsolatedKRSessionGate
        if not isinstance(gate,IsolatedKRSessionGate):return False
        return self._expire_prior_session(claim,gate)

    def _expire_prior_session(self,claim,gate):
        if not isinstance(claim,DurableDecisionClaim) or not gate.prior_session_item(claim.item):
            return False
        k=self.key(claim.scope,claim.lane);p,digest=encode(claim.item)
        with self.engine.begin() as c:
            owner=self._lock(c,k)
            if owner is None or owner["term"]!=claim.term or not gate.prior_session_item(claim.item):
                return False
            result=c.execute(self.events.update().where(self.events.c.lane_key==k,
                self.events.c.identity==claim.identity,self.events.c.symbol==claim.item.event.symbol,
                self.events.c.token==claim.token,self.events.c.term==claim.term,self.events.c.state=="CLAIMED",
                self.events.c.digest==digest,self.events.c.payload==p).values(
                state="SESSION_EXPIRED",token=None,term=None))
            return result.rowcount==1
