"""Isolated DA selected second hard-exit leg. No product, auth, or generic retry.

Only exact private PG fixture, prospective local raw receipt capture, original
PB1 ordinary hard decision and original LEGACY native settlement writer.
No configuration flag enables this in ordinary runtime.
"""
from __future__ import annotations
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass,asdict
from datetime import datetime,timezone
from hashlib import sha256
from threading import get_ident
from uuid import uuid4
import json,os
import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from trader.account_state import get_account_key
from trader.db.schema import schema_for_engine
from trader.db.trading_epoch import active_trading_epoch_id
from trader.db.repos import _coerce_uuid,_entry_meta_columns,json_sanitize,uuid_value_for_url
from trader.execution_state import SemanticActionIdentity
from trader.kr.hard_exit_balance_source import HardExitBalanceProof
from trader.kr.native_cumulative_amount import audit_native_sell_amount,exact_pair,exact_decimal
from trader.kr.hard_exit_logical_initial_fixture import SelectedInitial,roots,arms,_canonical,_digest,_scope
from trader.kr.hard_exit_prior_lineage_fixture import inspect_prior

_ACTION="SELL:HARD_STOP:FULL_EXIT"
_META=sa.MetaData()
receipts=sa.Table("validation_da_hard_native_receipts",_META,
    sa.Column("digest",sa.String(64),primary_key=True),sa.Column("scope",sa.String(64),nullable=False),
    sa.Column("raw_body",sa.Text,nullable=False),sa.Column("capture",sa.String,nullable=False),
    sa.Column("captured_at",sa.String,nullable=False),sa.Column("status",sa.String,nullable=False),
    sa.Column("order_id",sa.String),sa.Column("attempt_id",sa.String),sa.Column("cumulative",sa.Integer),
    sa.Column("amount",sa.String),
    sa.CheckConstraint("status IN ('PENDING','APPLIED')"))
legs=sa.Table("validation_da_hard_second_legs",_META,
    sa.Column("action_key",sa.String(64),primary_key=True),sa.Column("scope",sa.String(64),nullable=False),
    sa.Column("order_id",sa.String,nullable=False,unique=True),sa.Column("client_key",sa.String,nullable=False,unique=True),
    sa.Column("attempt_id",sa.String,nullable=False,unique=True),sa.Column("root_sha",sa.String(64),nullable=False),
    sa.Column("prior_sha",sa.String(64),nullable=False),sa.Column("body",sa.Text,nullable=False),
    sa.Column("body_sha",sa.String(64),nullable=False))
leg_arms=sa.Table("validation_da_hard_second_arms",_META,
    sa.Column("action_key",sa.String(64),primary_key=True),sa.Column("attempt_id",sa.String,nullable=False),
    sa.Column("leg_sha",sa.String(64),nullable=False),sa.Column("token",sa.String,nullable=False,unique=True),
    sa.Column("armed_at",sa.String,nullable=False),sa.Column("state",sa.String,nullable=False),sa.CheckConstraint("state='POSSIBLE_SEND'"))
ack_receipts=sa.Table("validation_da_hard_second_ack_receipts",_META,
    sa.Column("digest",sa.String(64),primary_key=True),sa.Column("scope",sa.String(64),nullable=False),
    sa.Column("token",sa.String,nullable=False),sa.Column("action_key",sa.String(64),nullable=False),
    sa.Column("attempt_id",sa.String,nullable=False),sa.Column("order_id",sa.String,nullable=False),
    sa.Column("client_key",sa.String,nullable=False),sa.Column("raw_body",sa.Text,nullable=False),
    sa.Column("normalized_body",sa.Text,nullable=False),sa.Column("observed_at",sa.String,nullable=False),sa.Column("status",sa.String,nullable=False),
    sa.Column("broker_odno",sa.String),sa.CheckConstraint("status IN ('PENDING','APPLIED')"))
_READ=ContextVar("validation_da_native_read",default=None)
_SECOND=ContextVar("validation_da_second_invocation",default=None)
_OBSERVATION=ContextVar("validation_da_second_observation",default=None)

class SelectedDenied(RuntimeError):pass
def need(ok,reason):
    if not ok:raise SelectedDenied(reason)
def idcol(col,value):return sa.cast(col,sa.String)==str(value)
def stamp(x):return x.isoformat() if isinstance(x,datetime) else None
def rowone(c,stmt,reason):
    r=c.execute(stmt).mappings().one_or_none()
    need(r is not None,reason)
    return r
def _raw_digest(scope,row):return _digest((scope,row))
def _ack_digest(scope,token,action,attempt,order,client,observed,raw,normalized):
    return _digest((scope,token,action,attempt,order,client,observed,raw,normalized))
def _aware(value):
    dt=datetime.fromisoformat(value) if type(value) is str else value
    need(isinstance(dt,datetime) and dt.tzinfo is not None,"ACK_CLOCK_UNPROVEN")
    return dt
def _receipt_ack_digest(row):
    return _ack_digest(row["scope"],row["token"],row["action_key"],row["attempt_id"],row["order_id"],row["client_key"],
        row["observed_at"],row["raw_body"],row["normalized_body"])


@dataclass
class _Read:
    mode:object
    book:object
    thread:int
    nonce:str
    captured:bool=False
    members:tuple=()
@dataclass(frozen=True)
class _Row:
    mode:object
    read:object
    digest:str
    raw:str
    order_id:str
    client:str
    qty:int
    amount:str
@dataclass(frozen=True)
class _Write:
    row:_Row
    conn:object
    txn:object
    ordinal:int
    attempt:str
    action_key:str
    prior_qty:int
    replay:bool
    position_econ:tuple
    claim_state:tuple
@dataclass(frozen=True)
class LegPlan:
    mode:object
    runtime:object
    identity:object
    proof:HardExitBalanceProof
    root_sha:str
    client:str
    qty:int
    price:float
    nonce:str
    thread:int
@dataclass
class _Second:
    mode:object
    plan:LegPlan
    conn:object
    txn:object
    attempt:str
    order_id:str
    body:str
    prior_sha:str
    root_sha:str
    consumed:bool=False
@dataclass(frozen=True)
class _PreparedSecond:
    inv:object
    target:int=10
    physical:int=7
    ordinal:int=2
@dataclass
class _Observe:
    mode:object
    conn:object
    txn:object
    thread:int
    key:str
    attempt:str
    state:str
    qty:int|None
    authoritative:bool
    used:bool=False

@dataclass
class Permit:
    mode:object
    plan:LegPlan
    identity:object
    claim:object
    order_id:str
    token:str
    used:bool=False
    ack_captured:bool=False

class SelectedResidual(SelectedInitial):
    def __init__(self,engine,*,scratch_root,position,account,book):
        need(engine.dialect.name=="postgresql" and os.environ.get("DA_HARD_RESIDUAL_FIXTURE")=="1","PG_SCRATCH_ONLY")
        super().__init__(engine,scratch_root=scratch_root,position=position,account=account)
        self.book=book
        _META.create_all(engine)
        book.selected_mode=self
        self.validation_fault=None

    def recognizes(self,identity):
        # All alternate SELL actions in this explicitly selected scratch cycle
        # deny through the private common-acquire hook. Other scopes unchanged.
        return _scope(identity)==self.scope and identity.action.strip().upper().startswith("SELL:")


    def _canonical_scope_key(self):
        return SemanticActionIdentity(*self.scope,_ACTION).action_key

    def _selected_action_row(self,row):
        if row is None:return False
        return tuple(row[k] for k in ("env","account_id","market","trading_epoch_id","strategy_owner","lifecycle_id"))==self.scope and str(row["action"]).startswith("SELL:")

    def guard_release(self,repo,c,identity,key,attempt):
        # Exact selected scope, even with missing marker/string alias. No
        # generic release for first/second hard lifecycle, no automatic retry.
        need(c.engine is self.engine and c.in_transaction(),"RECOVERY_CONN")
        if repo.actions.name!="execution_claims":return
        if key==self._canonical_scope_key() or (isinstance(identity,SemanticActionIdentity) and self.recognizes(identity)):
            raise SelectedDenied("SELECTED_GENERIC_RELEASE_DENIED")
        row=c.execute(sa.select(repo.actions).where(repo.actions.c.action_key==key).with_for_update()).mappings().one_or_none()
        need(not self._selected_action_row(row),"SELECTED_GENERIC_RELEASE_DENIED")

    def guard_observation(self,repo,c,identity,key,action,attempt,attempt_id,state,qty,authoritative):
        need(c.engine is self.engine and c.in_transaction(),"RECOVERY_CONN")
        if repo.actions.name!="execution_claims":return
        selected=key==self._canonical_scope_key() or self._selected_action_row(action) or (
            isinstance(identity,SemanticActionIdentity) and self.recognizes(identity))
        if not selected:return
        need(key==self._canonical_scope_key() and self._selected_action_row(action) and action["action"]==_ACTION
            and action["action_instance"] is None and attempt["action_key"]==key and attempt["attempt_id"]==attempt_id,
            "SELECTED_GENERIC_OBSERVATION_SCOPE")
        # Existing original action→attempt locks are already held. Original
        # acquire takes action lock before creating a new ordinal. A selected
        # ordinal2 or its actual persisted inventory requires a private grant
        # even if auxiliary markers were removed.
        has_second=attempt["attempt_no"]>=2 or c.execute(sa.select(repo.attempts.c.attempt_id).where(
            repo.attempts.c.action_key==key,repo.attempts.c.attempt_no>=2).limit(1)).scalar_one_or_none() is not None
        grant=_OBSERVATION.get()
        if grant is None:
            need(not has_second,"SELECTED_GENERIC_OBSERVATION_DENIED")
            return # explicit first-before-leg2 historical fixture compatibility; no product authority
        need(type(grant) is _Observe and grant.mode is self and grant.conn is c and grant.txn is c.get_transaction()
            and grant.thread==get_ident() and not grant.used
            and (grant.key,grant.attempt,grant.state,grant.qty,grant.authoritative)==(key,attempt_id,state,qty,authoritative)
            and type(authoritative) is bool,"SELECTED_OBSERVATION_GRANT")
        grant.used=True

    @contextmanager
    def _observation_grant(self,c,key,attempt,state,qty,auth):
        need(c.engine is self.engine and c.in_transaction() and _OBSERVATION.get() is None
            and type(auth) is bool,"SELECTED_GRANT_CONN")
        grant=_Observe(self,c,c.get_transaction(),get_ident(),key,attempt,state,qty,auth)
        token=_OBSERVATION.set(grant)
        try:
            yield
            need(grant.used,"SELECTED_GRANT_NOT_CONSUMED")
        finally:_OBSERVATION.reset(token)

    def _record_selected(self,repo,c,identity,*,attempt_id,state,cumulative_filled_qty,authoritative):
        with self._observation_grant(c,identity.action_key,attempt_id,state,cumulative_filled_qty,authoritative):
            return repo.record_observation(identity,attempt_id=attempt_id,state=state,cumulative_filled_qty=cumulative_filled_qty,
                authoritative=authoritative,_conn=c)

    @contextmanager
    def native_claim_grant(self,c,write):
        need(type(write) is _Write and write.conn is c and write.txn is c.get_transaction()
            and write.row.read is _READ.get() and write.row.read.thread==get_ident() and write.row.mode is self
            and write.action_key==self._canonical_scope_key(),"SELECTED_NATIVE_GRANT")
        physical=3 if write.ordinal==1 else 7
        state="FILLED" if write.row.qty==physical else "PARTIALLY_FILLED"
        with self._observation_grant(c,write.action_key,write.attempt,state,write.row.qty,True):
            yield

    def is_target(self,code):return str(code or "")==self.code
    def identity(self,runtime):
        return SemanticActionIdentity(env="practice",account_id=self.scope[1],market="KR",
            trading_epoch_id=self.epoch,strategy_owner="PB1",lifecycle_id=self.cycle,
            action=_ACTION,trade_date=runtime._now_kst.date())
    def now_source(self,runtime,proof=None):
        p=runtime.kis._current_hard_exit_balance_proof(runtime._balance_snapshot,runtime._balance_snapshot_source,self.code)
        need(type(p) is HardExitBalanceProof and p.account_sha==self.scope[1] and p.symbol==self.code
            and (p.holding,p.orderable)==(7,7) and (proof is None or p==proof),"CURRENT_SOURCE")
        need(runtime.env=="practice" and runtime.STRATEGY_NAME=="pb1_pullback_close"
            and runtime.orders_repo.engine is self.engine and runtime.intended_live and not runtime.dry_run
            and not runtime.force_block_live and runtime.order_allowed and runtime.trading_day
            and get_account_key(env="practice",kis=runtime.kis)==self.account,"RUNTIME_SCOPE")
        return p

    @contextmanager
    def native_invocation(self,book):
        need(book is self.book and _READ.get() is None,"READ_OWNER")
        inv=_Read(self,book,get_ident(),uuid4().hex)
        token=_READ.set(inv)
        try:yield
        finally:_READ.reset(token)

    def capture_response(self,book,response):
        inv=_READ.get()
        # A generic probe outside this explicit local fixture invocation does
        # not mint selected provenance. Its selected rows fail precheck.
        if type(inv) is not _Read or inv.mode is not self or inv.book is not book or inv.thread!=get_ident():return
        need(not inv.captured and type(response) is dict and response.get("rt_cd")=="0"
            and type(response.get("output1")) is list and len(response["output1"])<=32,"SINGLE_COMPLETE_FAKE_READ")
        seen={}
        for row in response["output1"]:
            need(type(row) is dict,"RAW_ROW")
            if row.get("pdno")!=self.code:continue
            raw=_canonical(row);digest=_raw_digest(self.scope_sha,row)
            need(len(raw)<=65536 and digest not in seen,"DUPLICATE_RAW_ROW")
            seen[digest]=raw
        with self.engine.begin() as c:
            self.writer_budget(c)
            for digest,raw in seen.items():
                result=c.execute(pg_insert(receipts).values(digest=digest,scope=self.scope_sha,raw_body=raw,
                    capture=inv.nonce,captured_at=datetime.now(timezone.utc).isoformat(),status="PENDING").on_conflict_do_nothing(index_elements=[receipts.c.digest]))
                need(result.rowcount in (0,1),"RECEIPT_INSERT")
                existing=rowone(c,sa.select(receipts).where(receipts.c.digest==digest),"RECEIPT_MISSING")
                need(existing["scope"]==self.scope_sha and existing["raw_body"]==raw,"RECEIPT_DIGEST_COLLISION")
        inv.members=tuple(seen.items());inv.captured=True

    def precheck_native(self,code,order,raw,evidence):
        if not self.is_target(code):return None
        inv=_READ.get()
        if (type(inv) is not _Read or inv.mode is not self or inv.thread!=get_ident() or not inv.captured
            or not isinstance(order,dict) or order.get("strategy")!="pb1_pullback_close" or order.get("side")!="SELL"
            or str(order.get("position_cycle_id"))!=self.cycle or str(order.get("trading_epoch_id"))!=self.epoch
            or type(raw) is not dict or type(evidence) is not dict):return False
        pair=exact_pair(raw,order.get("qty"))
        if pair is None or evidence.get("qty")!=pair[0] or exact_decimal(evidence.get("notional"))!=pair[1]:return False
        digest=_raw_digest(self.scope_sha,raw);serialized=_canonical(raw)
        if (digest,serialized) not in inv.members:return False
        return _Row(self,inv,digest,serialized,str(order["order_id"]),str(order["client_order_key"]),pair[0],str(pair[1]))

    @staticmethod
    def writer_budget(c):
        need(c.dialect.name=="postgresql" and c.in_transaction(),"WRITER_TRANSACTION")
        c.exec_driver_sql("SET LOCAL lock_timeout = '150ms'")
        c.exec_driver_sql("SET LOCAL statement_timeout = '2500ms'")

    def _scope_locks(self,c,ident):
        self.writer_budget(c)
        epoch=c.execute(sa.text("SELECT pg_try_advisory_xact_lock(hashtext(:identity))"),
            {"identity":f"trading-epoch:practice:{self.account}"}).scalar()
        need(epoch is True,"EPOCH_BUSY")
        scope=json.dumps(_scope(ident),separators=(",",":"))
        lock_id=int.from_bytes(sha256(scope.encode("utf-8")).digest()[:8],"big",signed=True)
        need(c.execute(sa.select(sa.func.pg_try_advisory_xact_lock(lock_id))).scalar() is True,"LIFECYCLE_BUSY")
        need(str(active_trading_epoch_id(c,env="practice",account_id=self.account,required=True))==self.epoch,"EPOCH_CHANGED")

    def _root(self,c,key):
        root=rowone(c,sa.select(roots).where(roots.c.action_key==key),"ROOT_MISSING")
        body=json.loads(root["body"])
        need(root["scope"]==self.scope_sha and _digest(body)==root["body_sha"] and body["scope"]==list(self.scope)
            and root["target"]==10 and root["physical"]==3 and body["action"]==key,"ROOT_SCOPE")
        arm=rowone(c,sa.select(arms).where(arms.c.action_key==key),"FIRST_ARM")
        need(arm["state"]=="POSSIBLE_SEND" and arm["root_sha"]==root["body_sha"] and arm["attempt_id"]==root["attempt_id"],"FIRST_ARM_BIND")
        return root,body,arm

    def _lock_rows(self,c,identity,second_order=None):
        # Exact selected NOWAIT order(s)→position→action→attempts after
        # existing epoch/lifecycle advisory. No app lock or network.
        s=schema_for_engine(self.engine);root,body,_=self._root(c,identity.action_key)
        for oid in (body["order_id"],second_order):
            if oid is not None:rowone(c,sa.select(s.orders.c.order_id).where(idcol(s.orders.c.order_id,oid)).with_for_update(nowait=True),"ORDER_LOCK")
        rowone(c,sa.select(s.positions.c.position_id).where(idcol(s.positions.c.position_id,body["position_id"])).with_for_update(nowait=True),"POSITION_LOCK")
        rowone(c,sa.select(s.execution_claims.c.action_key).where(s.execution_claims.c.action_key==identity.action_key).with_for_update(nowait=True),"ACTION_LOCK")
        c.execute(sa.select(s.execution_attempts.c.attempt_id).where(s.execution_attempts.c.action_key==identity.action_key).order_by(s.execution_attempts.c.attempt_no).with_for_update(nowait=True)).all()
        return root,body

    def _stable_first(self,c,identity,*,lock_prior=False):
        s=schema_for_engine(self.engine);root,body,arm=self._root(c,identity.action_key)
        stmt=sa.select(s.orders).where(idcol(s.orders.c.order_id,body["order_id"]))
        if lock_prior:stmt=stmt.with_for_update(nowait=True)
        order=rowone(c,stmt,"FIRST_ORDER")
        fill=rowone(c,sa.select(s.fills).where(idcol(s.fills.c.order_id,body["order_id"])),"FIRST_FILL")
        attempt=rowone(c,sa.select(s.execution_attempts).where(s.execution_attempts.c.attempt_id==root["attempt_id"]),"FIRST_ATTEMPT")
        pos=rowone(c,sa.select(s.positions).where(idcol(s.positions.c.position_id,body["position_id"])),"FIRST_POSITION")
        req=order["request_json"];ack=order["response_json"]
        need(type(req) is dict and type(ack) is dict and order["client_order_key"]==root["client_key"]
            and order["status"]=="FILLED" and order["qty"]==3 and order["side"]=="SELL"
            and str(order["position_cycle_id"])==self.cycle and str(order["portfolio_epoch_id"])==self.portfolio
            and str(order["trading_epoch_id"])==self.epoch and order["code"]==self.code,"FIRST_ORDER_SCOPE")
        base={k:v for k,v in req.items() if k not in {"_reconcile_observation","_reconcile_observation_history"}}
        need(_digest(base)==body["request_sha"] and "_reconcile_observation_legacy" not in req,"FIRST_REQUEST")
        hist=req["_reconcile_observation_history"];last=req["_reconcile_observation"]
        need(type(hist) is list and len(hist)==1 and type(last) is dict,"FIRST_HISTORY")
        applied=c.execute(sa.select(receipts).where(receipts.c.scope==self.scope_sha,
            receipts.c.order_id==body["order_id"],receipts.c.status=="APPLIED").order_by(receipts.c.cumulative)).mappings().all()
        need(len(applied)==2 and [(z["cumulative"],z["amount"]) for z in applied]==[(1,"94"),(3,"282")]
            and all(z["attempt_id"]==root["attempt_id"] for z in applied),"FIRST_PROSPECTIVE_RAW")
        for obs,raw in zip((hist[0],last),applied):
            need({k:v for k,v in obs.items() if k!="kis_row"}==base
                and _canonical(obs["kis_row"])==raw["raw_body"] and _raw_digest(self.scope_sha,obs["kis_row"])==raw["digest"],"FIRST_RAW_HISTORY")
        need(fill["raw_json"]["kis_response"]==last["kis_row"],"FIRST_FILL_RAW")
        need(attempt["action_key"]==identity.action_key and attempt["attempt_no"]==1 and attempt["requested_qty"]==3
            and attempt["cumulative_filled_qty"]==3 and attempt["attempt_state"]=="FILLED" and attempt["authoritative"] is True,"FIRST_TERMINAL")
        audit=audit_native_sell_amount(dict(order)|{"scope_account":self.account},[dict(fill)],dict(pos),account=self.account)
        need(audit.get("reason") is None and audit.get("qty")==3 and audit.get("notional")=="282","FIRST_ORIGINAL_AMOUNT_AUDIT")
        order_mark=pos["position_meta"]["sell_execution_reconcile"][body["order_id"]]
        stable=_digest(dict(root=root["body_sha"],first_arm=arm["token"],order=dict(
            id=body["order_id"],client=order["client_order_key"],broker=order["broker_order_id"],qty=order["qty"],
            req=req,ack=ack,submitted=stamp(order["submitted_at"]),acked=stamp(order["acked_at"])),
            fill=dict(id=str(fill["fill_id"]),qty=fill["qty"],price=fill["price"],fee=fill["fee"],tax=fill["tax"],
                raw=fill["raw_json"],meta=fill["fill_meta_json"],at=stamp(fill["filled_at"])),
            raw=[dict(digest=z["digest"],body=z["raw_body"],capture=z["capture"],captured_at=z["captured_at"]) for z in applied],
            position_mark=order_mark,attempt=attempt["attempt_id"],audit=audit))
        return stable,root,body,pos

    def _no_pending(self,c,except_digest=None):
        stmt=sa.select(receipts.c.digest).where(receipts.c.scope==self.scope_sha,receipts.c.status=="PENDING")
        if except_digest is not None:stmt=stmt.where(receipts.c.digest!=except_digest)
        need(c.execute(stmt.limit(1)).scalar_one_or_none() is None,"PENDING_NATIVE_DEBT")

    def _key(self,identity,root):
        return "kr-hard-exit-leg-v1:"+_digest((self.scope, self.portfolio, identity.action_key,root["body_sha"],2))

    def choose_second(self,runtime,code,lifecycle,action,stage,reason,snapshot,qty,mark):
        if not self.is_target(code) or snapshot is None:return None
        if snapshot.action_state!="PARTIALLY_SATISFIED" or snapshot.active_attempt_id:return None
        need(code==self.code and lifecycle==self.cycle and action==_ACTION and stage=="FULL_EXIT"
            and reason=="EXIT_HARD_STOP" and (snapshot.target_qty,snapshot.cumulative_filled_qty,snapshot.remaining_target_qty,qty)==(10,3,7,7),
            "SECOND_EXACT_HARD_ONLY")
        p=self.now_source(runtime);identity=self.identity(runtime)
        with self.engine.begin() as c:
            self._scope_locks(c,identity)
            self._lock_rows(c,identity)
            prior,reason=inspect_prior(self,runtime,p,identity,c)
            need(prior is not None,"PRIOR:"+str(reason))
            self._no_pending(c)
            stable,root,_,_=self._stable_first(c,identity)
            need(c.execute(sa.select(legs.c.action_key).where(legs.c.action_key==identity.action_key)).scalar_one_or_none() is None,"SECOND_EXISTS")
        return LegPlan(self,runtime,identity,p,root["body_sha"],self._key(identity,root),7,float(mark),uuid4().hex,get_ident())

    def _validate_plan(self,plan,runtime):
        need(type(plan) is LegPlan and plan.mode is self and plan.runtime is runtime and plan.thread==get_ident()
            and self.identity(runtime).action_key==plan.identity.action_key and self.now_source(runtime,plan.proof)==plan.proof,"PLAN_CURRENT")

    def reserve_second(self,runtime,plan,kwargs):
        self._validate_plan(plan,runtime)
        need(kwargs["client_order_key"]==plan.client and kwargs["qty"]==7 and kwargs["code"]==self.code and kwargs["side"]=="SELL"
            and kwargs["stage"]=="FULL_EXIT" and kwargs["ord_type"]=="MARKET" and kwargs["env"]=="practice"
            and kwargs["strategy"]=="pb1_pullback_close" and kwargs["sid"]==1 and kwargs["mode"]==1
            and kwargs["market"]=="J" and str(kwargs["run_id"])==str(runtime.run_id) and kwargs["status"]=="CREATED"
            and kwargs["account_id"]==self.account and str(kwargs["position_cycle_id"])==self.cycle
            and str(kwargs["portfolio_epoch_id"])==self.portfolio and float(kwargs["limit_price"])==plan.price
            and "expected_trading_epoch_id" not in kwargs,"SECOND_INTENT_ARGS")
        repo=runtime.orders_repo._execution_claim_repo;s=schema_for_engine(self.engine)
        with self.engine.begin() as c:
            self._scope_locks(c,plan.identity);self._lock_rows(c,plan.identity)
            self._validate_plan(plan,runtime)
            prior,reason=inspect_prior(self,runtime,plan.proof,plan.identity,c)
            need(prior is not None,"PRIOR:"+str(reason))
            self._no_pending(c)
            stable,root,first_body,pos=self._stable_first(c,plan.identity)
            need(root["body_sha"]==plan.root_sha and self._key(plan.identity,root)==plan.client,"SECOND_KEY")
            need(c.execute(sa.select(legs.c.action_key).where(legs.c.action_key==plan.identity.action_key)).scalar_one_or_none() is None,"SECOND_ALREADY_EXISTS")
            need(c.execute(sa.select(s.orders.c.order_id).where(s.orders.c.env=="practice",s.orders.c.client_order_key==plan.client)).scalar_one_or_none() is None,"SECOND_CLIENT_EXISTS")
            run=c.execute(sa.select(s.runs.c.run_id).where(idcol(s.runs.c.run_id,runtime.run_id))).scalar_one_or_none()
            need(run is not None,"ORIGINAL_RUN")
            request=json_sanitize(kwargs["request_json"])
            need(type(request) is dict and request.get("strategy_owner") in ("KR_STANDARD","PB1")
                and request.get("semantic_action")==_ACTION and request.get("exit_reason")=="EXIT_HARD_STOP"
                and request.get("position_lifecycle_id")==self.cycle and request.get("pre_order_holding_qty")==7
                and request.get("pre_order_orderable_qty")==7 and request.get("requested_qty")==7 and request.get("submitted_qty")==7
                and request.get("profit_capture_stage") is None,"SECOND_ORIGINAL_REQUEST")
            # Exact original ordinary create_intent payload normalization (no
            # BUY/TP/legacy branches or generic existing-row reuse).
            request["strategy_owner"]="PB1"
            db_url=str(self.engine.url)
            oid=_coerce_uuid(None,uses_native_uuid=s.uses_native_uuid,database_url=db_url)
            vals=dict(order_id=oid,env="practice",position_cycle_id=self.cycle,portfolio_epoch_id=self.portfolio,trading_epoch_id=self.epoch,
                run_id=uuid_value_for_url(db_url,runtime.run_id),strategy="pb1_pullback_close",sid=1,mode=1,
                code=self.code,market="J",side="SELL",ord_type="MARKET",qty=7,limit_price=plan.price,stage="FULL_EXIT",
                client_order_key=plan.client,status="CREATED",request_json=request,**_entry_meta_columns(None,json_field="entry_meta_json"))
            inserted=c.execute(sa.insert(s.orders).values(**vals).returning(s.orders.c.order_id)).scalar_one()
            need(str(inserted)==str(oid),"SECOND_INTENT_INSERT")
            created_at=c.execute(sa.select(s.orders.c.created_at).where(idcol(s.orders.c.order_id,oid))).scalar_one()
            need(_aware(created_at)<=datetime.now(timezone.utc),"SECOND_INTENT_CREATED_CLOCK")
            attempt=uuid4().hex
            body=dict(kind="VALIDATION_SECOND_ACK_ATOMIC_V1",scope=self.scope_sha,root_sha=root["body_sha"],first_order=first_body["order_id"],
                action=plan.identity.action_key,ordinal=2,client=plan.client,order_id=str(oid),attempt=attempt,
                prior_sha=stable,prior_read_sha=prior.proof_sha,source=asdict(plan.proof),request_sha=_digest(request),
                target=10,physical=7,run_id=str(runtime.run_id),price=plan.price,created_at=_aware(created_at).isoformat(),nonce=plan.nonce)
            inv=_Second(self,plan,c,c.get_transaction(),attempt,str(oid),_canonical(body),stable,root["body_sha"])
            ctx=_SECOND.set(inv)
            try:
                claim=repo.acquire(plan.identity,attempt_id=attempt,requested_qty=7,client_order_key=plan.client,
                    fresh_validation=True,allow_partial_retry=False,_conn=c)
                need(claim.acquired and inv.consumed,"SECOND_CLAIM_DENIED")
                self._validate_plan(plan,runtime)
            finally:_SECOND.reset(ctx)
        return str(oid),claim

    def prepare(self,repo,conn,identity,attempt_id,qty,client):
        inv=_SECOND.get()
        if type(inv) is not _Second:return super().prepare(repo,conn,identity,attempt_id,qty,client)
        if (inv.mode is not self or inv.consumed or inv.conn is not conn or inv.txn is not conn.get_transaction()
            or repo.engine is not self.engine or identity!=inv.plan.identity or attempt_id!=inv.attempt or qty!=7 or client!=inv.plan.client):return None
        self._validate_plan(inv.plan,inv.plan.runtime)
        stable,root,_,pos=self._stable_first(conn,identity)
        need(stable==inv.prior_sha and root["body_sha"]==inv.root_sha and pos["qty"]==7,"SECOND_FIRST_CHANGED")
        # Caller has already inserted exact new intent in this transaction.
        s=schema_for_engine(self.engine)
        row=rowone(conn,sa.select(s.orders).where(idcol(s.orders.c.order_id,inv.order_id)),"SECOND_INTENT_MISSING")
        body=json.loads(inv.body)
        self._second_order_exact(row,body)
        need(row["client_order_key"]==client and row["status"]=="CREATED" and row["qty"]==7,"SECOND_INTENT_CHANGED")
        inv.consumed=True
        return _PreparedSecond(inv)

    def verify_second_locked(self,repo,c,prepared,row):
        need(type(prepared) is _PreparedSecond and prepared.inv is _SECOND.get() and prepared.inv.conn is c
            and prepared.inv.txn is c.get_transaction(),"SECOND_CONTEXT")
        need(row["action_key"]==prepared.inv.plan.identity.action_key and row["target_qty"]==10
            and row["cumulative_filled_qty"]==3 and row["remaining_target_qty"]==7
            and row["active_attempt_id"] is None and row["action_state"]=="PARTIALLY_SATISFIED","SECOND_OLD_MATRIX")

    def created_second(self,repo,c,prepared,attempt_no):
        inv=prepared.inv
        need(attempt_no==2 and inv is _SECOND.get() and inv.conn is c and inv.txn is c.get_transaction(),"SECOND_ORDINAL")
        a=rowone(c,sa.select(repo.actions).where(repo.actions.c.action_key==inv.plan.identity.action_key),"SECOND_ACTION")
        t=rowone(c,sa.select(repo.attempts).where(repo.attempts.c.attempt_id==inv.attempt),"SECOND_ATTEMPT")
        need((a["target_qty"],a["filled_qty_before_attempt"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"],a["action_state"])
            ==(10,3,None,None,inv.attempt,"IN_FLIGHT"),"SECOND_ACTION_MATRIX")
        need((t["attempt_no"],t["requested_qty"],t["attempt_state"],t["cumulative_filled_qty"],t["authoritative"])
            ==(2,7,"CREATED",None,False),"SECOND_ATTEMPT_MATRIX")
        c.execute(sa.insert(legs).values(action_key=inv.plan.identity.action_key,scope=self.scope_sha,order_id=inv.order_id,
            client_key=inv.plan.client,attempt_id=inv.attempt,root_sha=inv.root_sha,prior_sha=inv.prior_sha,
            body=inv.body,body_sha=_digest(json.loads(inv.body))))
        self._validate_plan(inv.plan,inv.plan.runtime)

    def _leg(self,c,plan=None,key=None):
        key=key if key is not None else plan.identity.action_key
        row=rowone(c,sa.select(legs).where(legs.c.action_key==key),"SECOND_LEG")
        body=json.loads(row["body"])
        need(row["scope"]==self.scope_sha and _digest(body)==row["body_sha"] and body["action"]==key and body["ordinal"]==2
            and body["kind"]=="VALIDATION_SECOND_ACK_ATOMIC_V1" and body["target"]==10 and body["physical"]==7 and body["prior_sha"]==row["prior_sha"] and body["root_sha"]==row["root_sha"]
            and body["attempt"]==row["attempt_id"] and body["client"]==row["client_key"] and body["order_id"]==row["order_id"],"SECOND_LEG_BODY")
        if plan is not None:need(row["client_key"]==plan.client and body["source"]==json.loads(_canonical(asdict(plan.proof))),"SECOND_SOURCE_BODY")
        return row,body

    def _second_order_exact(self,row,body,observations=False):
        req=row["request_json"]
        need(type(req) is dict and "_reconcile_observation_legacy" not in req,"SECOND_REQUEST_SHAPE")
        base={k:v for k,v in req.items() if k not in {"_reconcile_observation","_reconcile_observation_history"}} if observations else req
        need(str(row["order_id"])==body["order_id"] and row["client_order_key"]==body["client"]
            and row["env"]=="practice" and row["strategy"]=="pb1_pullback_close" and row["sid"]==1 and row["mode"]==1
            and row["code"]==self.code and row["market"]=="J" and row["side"]=="SELL" and row["stage"]=="FULL_EXIT"
            and row["ord_type"]=="MARKET" and row["qty"]==7 and float(row["limit_price"])==body["price"]
            and str(row["run_id"])==body["run_id"] and _aware(row["created_at"])==_aware(body["created_at"]) and str(row["trading_epoch_id"])==self.epoch
            and str(row["portfolio_epoch_id"])==self.portfolio and str(row["position_cycle_id"])==self.cycle
            and _digest(base)==body["request_sha"],"SECOND_ORIGINAL_ORDER_SCOPE")

    def _second_inventory(self,c,identity,leg,body,*,before_send=False):
        s=schema_for_engine(self.engine);o=s.orders;f=s.fills;a=s.execution_claims;t=s.execution_attempts
        root,first_body,_=self._root(c,identity.action_key)
        first=rowone(c,sa.select(o).where(idcol(o.c.order_id,first_body["order_id"])),"FIRST_INVENTORY")
        own=rowone(c,sa.select(o).where(idcol(o.c.order_id,leg["order_id"])),"SECOND_INVENTORY")
        self._second_order_exact(own,body,observations=not before_send)
        broker_aliases=[str(x).strip().lstrip("0") for x in (first["kis_odno"],first["broker_order_id"],own["kis_odno"],own["broker_order_id"]) if x]
        need(all(x.isascii() and x.isdigit() for x in broker_aliases),"SECOND_BROKER_ALIAS")
        order_ids=c.execute(sa.select(o.c.order_id).where(o.c.env=="practice",sa.or_(
            o.c.client_order_key.in_((root["client_key"],leg["client_key"])),
            sa.and_(o.c.side=="SELL",idcol(o.c.position_cycle_id,self.cycle),idcol(o.c.trading_epoch_id,self.epoch)),
            sa.and_(idcol(o.c.trading_epoch_id,self.epoch),sa.or_(
                sa.func.ltrim(sa.func.trim(o.c.kis_odno),"0").in_(broker_aliases),
                sa.func.ltrim(sa.func.trim(o.c.broker_order_id),"0").in_(broker_aliases)))))).scalars().all()
        need(sorted(str(x) for x in order_ids)==sorted((first_body["order_id"],leg["order_id"])),"SECOND_ORDER_INVENTORY")
        fills=c.execute(sa.select(f.c.order_id).where(sa.or_(
            idcol(f.c.order_id,first_body["order_id"]),idcol(f.c.order_id,leg["order_id"]),
            sa.and_(f.c.env=="practice",f.c.side=="SELL",idcol(f.c.position_cycle_id,self.cycle),idcol(f.c.trading_epoch_id,self.epoch))))).scalars().all()
        fill_ids=[str(x) for x in fills]
        need(fill_ids.count(first_body["order_id"])==1 and fill_ids.count(leg["order_id"])<=(0 if before_send else 1)
            and set(fill_ids).issubset({first_body["order_id"],leg["order_id"]}),"SECOND_FILL_INVENTORY")
        action_keys=c.execute(sa.select(a.c.action_key).where(a.c.env=="practice",a.c.account_id==self.scope[1],
            a.c.market=="KR",a.c.trading_epoch_id==self.epoch,a.c.lifecycle_id==self.cycle)).scalars().all()
        need(action_keys==[identity.action_key],"SECOND_ACTION_INVENTORY")
        attempt_ids=c.execute(sa.select(t.c.attempt_id).where(sa.or_(t.c.action_key==identity.action_key,
            t.c.client_order_key.in_((root["client_key"],leg["client_key"]))))).scalars().all()
        need(sorted(attempt_ids)==sorted((root["attempt_id"],leg["attempt_id"])),"SECOND_ATTEMPT_INVENTORY")
        return own

    def _own_pending_matrix(self,c,plan,claim,order_id,unresolved=False):
        s=schema_for_engine(self.engine);leg,body=self._leg(c,plan)
        need(leg["attempt_id"]==claim.attempt_id and leg["order_id"]==str(order_id),"SECOND_CLAIM_BIND")
        stable,root,_,pos=self._stable_first(c,plan.identity)
        need(stable==leg["prior_sha"] and root["body_sha"]==leg["root_sha"] and pos["qty"]==7 and pos["status"]=="OPEN","SECOND_PRIOR_AT_ARM")
        self._no_pending(c)
        o=self._second_inventory(c,plan.identity,leg,body,before_send=True)
        need(o["status"]=="CREATED" and o["qty"]==7 and o["client_order_key"]==plan.client
            and all(o[k] is None for k in ("kis_odno","broker_order_id","submitted_at","acked_at"))
            and _digest(o["request_json"])==body["request_sha"],"SECOND_OWN_CREATED")
        need(c.execute(sa.select(s.fills.c.fill_id).where(idcol(s.fills.c.order_id,order_id)).limit(1)).scalar_one_or_none() is None,"SECOND_OWN_ECON")
        a=rowone(c,sa.select(s.execution_claims).where(s.execution_claims.c.action_key==plan.identity.action_key),"SECOND_OWN_ACTION")
        t=rowone(c,sa.select(s.execution_attempts).where(s.execution_attempts.c.attempt_id==claim.attempt_id),"SECOND_OWN_ATTEMPT")
        need((a["target_qty"],a["filled_qty_before_attempt"],a["active_attempt_id"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["action_state"])
            ==(10,3,claim.attempt_id,None,None,"UNCERTAIN" if unresolved else "IN_FLIGHT"),"SECOND_OWN_ACTION_STATE")
        need((t["attempt_no"],t["requested_qty"],t["cumulative_filled_qty"],t["authoritative"],t["attempt_state"])
            ==(2,7,None,False,"UNRESOLVED" if unresolved else "CREATED"),"SECOND_OWN_ATTEMPT_STATE")
        return leg

    def arm_second(self,runtime,plan,claim,order_id):
        self._validate_plan(plan,runtime)
        repo=runtime.orders_repo._execution_claim_repo
        with self.engine.begin() as c:
            self._scope_locks(c,plan.identity);self._lock_rows(c,plan.identity,order_id)
            leg=self._own_pending_matrix(c,plan,claim,order_id)
            self._validate_plan(plan,runtime)
            snap=self._record_selected(repo,c,plan.identity,attempt_id=claim.attempt_id,state="UNRESOLVED",cumulative_filled_qty=None,authoritative=False)
            need(snap.action_state=="UNCERTAIN" and snap.active_attempt_id==claim.attempt_id,"SECOND_ARM_UNKNOWN")
            token=uuid4().hex
            c.execute(sa.insert(leg_arms).values(action_key=plan.identity.action_key,attempt_id=claim.attempt_id,
                leg_sha=leg["body_sha"],token=token,armed_at=datetime.now(timezone.utc).isoformat(),state="POSSIBLE_SEND"))
            self._validate_plan(plan,runtime)
        return Permit(self,plan,plan.identity,claim,str(order_id),token)

    def consume_second(self,runtime,permit):
        need(type(permit) is Permit and permit.mode is self and not permit.used,"SECOND_PERMIT")
        permit.used=True
        self._validate_plan(permit.plan,runtime)
        with self.engine.begin() as c:
            self._scope_locks(c,permit.identity);self._lock_rows(c,permit.identity,permit.order_id)
            leg=self._own_pending_matrix(c,permit.plan,permit.claim,permit.order_id,unresolved=True)
            arm=rowone(c,sa.select(leg_arms).where(leg_arms.c.action_key==permit.identity.action_key),"SECOND_ARM_MISSING")
            need(arm["token"]==permit.token and arm["attempt_id"]==permit.claim.attempt_id and arm["leg_sha"]==leg["body_sha"]
                and arm["state"]=="POSSIBLE_SEND","SECOND_ARM_BIND")
            self._validate_plan(permit.plan,runtime)
        self._validate_plan(permit.plan,runtime)
        return True

    def _receipt_identity(self,c,raw):
        root=rowone(c,sa.select(roots).where(roots.c.scope==self.scope_sha),"NATIVE_ROOT")
        date=datetime.strptime(raw["ord_dt"],"%Y%m%d").date()
        identity=SemanticActionIdentity(env="practice",account_id=self.scope[1],market="KR",trading_epoch_id=self.epoch,
            strategy_owner="PB1",lifecycle_id=self.cycle,action=_ACTION,trade_date=date)
        need(identity.action_key==root["action_key"],"NATIVE_ROOT_KEY")
        return identity

    def _claim_matrix(self,c,identity):
        s=schema_for_engine(self.engine)
        a=rowone(c,sa.select(s.execution_claims).where(s.execution_claims.c.action_key==identity.action_key),"NATIVE_ACTION")
        return (a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"],a["action_state"])
    def _position_econ(self,c,body):
        s=schema_for_engine(self.engine)
        pos=rowone(c,sa.select(s.positions).where(idcol(s.positions.c.position_id,body["position_id"])),"NATIVE_POSITION")
        return (pos["qty"],pos["total_cost"],pos["realized_pnl"],pos["status"])

    def before_native_apply(self,c,ref,source_order,evidence,fill_kwargs):
        need(type(ref) is _Row and ref.mode is self and ref.read is _READ.get() and c.engine is self.engine
            and c.in_transaction() and ref.read.thread==get_ident(),"NATIVE_WRITER_CONTEXT")
        s=schema_for_engine(self.engine);raw=json.loads(ref.raw)
        identity=self._receipt_identity(c,raw)
        root,body,first_arm=self._root(c,identity.action_key)
        rec=rowone(c,sa.select(receipts).where(receipts.c.digest==ref.digest).with_for_update(nowait=True),"NATIVE_INBOX")
        need(rec["scope"]==self.scope_sha and rec["raw_body"]==ref.raw and _raw_digest(self.scope_sha,raw)==ref.digest,"NATIVE_INBOX_BIND")
        order=rowone(c,sa.select(s.orders).where(idcol(s.orders.c.order_id,ref.order_id)),"NATIVE_ORDER")
        need(str(source_order["order_id"])==ref.order_id and source_order["client_order_key"]==ref.client
            and order["client_order_key"]==ref.client and order["code"]==self.code and order["side"]=="SELL"
            and str(order["trading_epoch_id"])==self.epoch and str(order["position_cycle_id"])==self.cycle
            and str(order["portfolio_epoch_id"])==self.portfolio and order["kis_odno"]==raw.get("odno")
            and order["broker_order_id"]==order["kis_odno"] and order["status"] in ("ACKED","SUBMITTED","PARTIAL_FILLED","FILLED")
            and type(order["response_json"]) is dict and type(order["response_json"].get("output")) is dict
            and order["response_json"]["output"].get("ODNO")==order["kis_odno"],"NATIVE_ORDER_ACK")
        if ref.client==root["client_key"]:
            ordinal=1;attempt=root["attempt_id"];physical=3
            need(ref.order_id==body["order_id"],"NATIVE_FIRST_BIND")
            existing_leg=c.execute(sa.select(legs.c.action_key).where(legs.c.action_key==identity.action_key)).scalar_one_or_none()
            if existing_leg is not None:
                future,future_body=self._leg(c,key=identity.action_key)
                self._second_inventory(c,identity,future,future_body,before_send=False)
                stable,_,_,_=self._stable_first(c,identity)
                need(stable==future["prior_sha"],"FIRST_PRIOR_REPLAY_CHANGED")
        else:
            leg,legbody=self._leg(c,key=identity.action_key)
            self._second_inventory(c,identity,leg,legbody,before_send=False)
            ordinal=2;attempt=leg["attempt_id"];physical=7
            need(ref.client==leg["client_key"] and ref.order_id==leg["order_id"],"NATIVE_SECOND_BIND")
            arm=rowone(c,sa.select(leg_arms).where(leg_arms.c.action_key==identity.action_key),"NATIVE_SECOND_ARM")
            need(arm["attempt_id"]==attempt and arm["leg_sha"]==leg["body_sha"] and arm["state"]=="POSSIBLE_SEND","NATIVE_SECOND_ARM_BIND")
            ack_rows=c.execute(sa.select(ack_receipts).where(ack_receipts.c.scope==self.scope_sha,
                ack_receipts.c.attempt_id==attempt)).mappings().all()
            need(len(ack_rows)==1,"NATIVE_SECOND_ACK_INVENTORY")
            ack=ack_rows[0];ack_body=json.loads(ack["normalized_body"]);ack_raw=json.loads(ack["raw_body"])
            need(ack["status"]=="APPLIED" and ack["token"]==arm["token"] and ack["action_key"]==identity.action_key
                and ack["order_id"]==ref.order_id and ack["client_key"]==ref.client and ack["broker_odno"]==order["kis_odno"]
                and _receipt_ack_digest(ack)==ack["digest"]
                and _aware(order["created_at"])<=_aware(arm["armed_at"])<=_aware(ack["observed_at"])<=_aware(order["submitted_at"])<=_aware(order["acked_at"])
                and _canonical(json_sanitize(ack_raw))==ack["normalized_body"]
                and all(order["response_json"].get(k)==v for k,v in ack_body.items()),"NATIVE_SECOND_ACK_LINEAGE")
            stable,_,_,_=self._stable_first(c,identity,lock_prior=True)
            need(stable==leg["prior_sha"],"NATIVE_PRIOR_CHANGED")
        need(order["qty"]==physical and raw.get("ord_qty")==str(physical) and raw.get("pdno")==self.code
            and raw.get("sll_buy_dvsn_cd")=="01" and raw.get("cncl_yn")=="N"
            and 0<ref.qty<=physical and raw.get("ord_stat_cd")==("FILLED" if ref.qty==physical else "PARTIAL_FILLED"),"NATIVE_TYPED_CUMULATIVE")
        # No arbitrary wrapper economics: exact raw parsed by original helper,
        # exact original native_fill_kwargs consumed by original writer.
        need(type(fill_kwargs) is dict and fill_kwargs["qty"]==ref.qty
            and _canonical(fill_kwargs["raw_json"]["kis_response"])==ref.raw
            and str(fill_kwargs["order_id"])==ref.order_id and fill_kwargs["kis_odno"]==order["kis_odno"]
            and evidence["evidence_id"]==fill_kwargs["trade_id"] and exact_decimal(evidence["notional"])==exact_decimal(ref.amount),"NATIVE_ORIGINAL_PROJECTION")
        attempt_row=rowone(c,sa.select(s.execution_attempts).where(s.execution_attempts.c.attempt_id==attempt),"NATIVE_ATTEMPT")
        need(attempt_row["action_key"]==identity.action_key and attempt_row["attempt_no"]==ordinal
            and attempt_row["client_order_key"]==ref.client and attempt_row["requested_qty"]==physical,"NATIVE_ATTEMPT_BIND")
        applied=c.execute(sa.select(receipts).where(receipts.c.scope==self.scope_sha,receipts.c.order_id==ref.order_id,
            receipts.c.status=="APPLIED").order_by(receipts.c.cumulative)).mappings().all()
        max_qty=applied[-1]["cumulative"] if applied else 0
        replay=rec["status"]=="APPLIED"
        if replay:
            need(rec["order_id"]==ref.order_id and rec["attempt_id"]==attempt and rec["cumulative"]==ref.qty
                and rec["amount"]==ref.amount and ref.qty==max_qty,"NATIVE_OLD_REPLAY_NO_APPLY")
        else:
            need(rec["status"]=="PENDING" and rec["order_id"] is None and rec["attempt_id"] is None
                and ref.qty>max_qty and (not applied or exact_decimal(ref.amount)>exact_decimal(applied[-1]["amount"])),"NATIVE_CUMULATIVE_CONTRADICTION")
            # A newly observed unknown/contradictory raw receipt remains PENDING
            # and blocks new selected economics, never suppresses exact history.
            self._no_pending(c,except_digest=ref.digest)
            need(attempt_row["attempt_state"] in ("ACKED","PARTIALLY_FILLED"),"NATIVE_ATTEMPT_NOT_ACTIVE")
        return _Write(ref,c,c.get_transaction(),ordinal,attempt,identity.action_key,max_qty,replay,
            self._position_econ(c,body),self._claim_matrix(c,identity))

    def after_native_apply(self,c,write):
        need(type(write) is _Write and write.conn is c and write.txn is c.get_transaction() and write.row.read is _READ.get(),"NATIVE_WRITE_CONTEXT")
        ref=write.row;raw=json.loads(ref.raw)
        s=schema_for_engine(self.engine);identity=self._receipt_identity(c,raw)
        root,body,_=self._root(c,identity.action_key)
        order=rowone(c,sa.select(s.orders).where(idcol(s.orders.c.order_id,ref.order_id)),"NATIVE_SAVED_ORDER")
        fill=rowone(c,sa.select(s.fills).where(idcol(s.fills.c.order_id,ref.order_id)),"NATIVE_SAVED_FILL")
        pos=rowone(c,sa.select(s.positions).where(idcol(s.positions.c.position_id,body["position_id"])),"NATIVE_SAVED_POSITION")
        attempt=rowone(c,sa.select(s.execution_attempts).where(s.execution_attempts.c.attempt_id==write.attempt),"NATIVE_SAVED_ATTEMPT")
        physical=3 if write.ordinal==1 else 7
        need(order["status"]==("FILLED" if ref.qty==physical else "PARTIAL_FILLED")
            and order["qty"]==physical and order["response_json"].get("confirmed_fill_qty")==ref.qty
            and exact_decimal(order["response_json"].get("confirmed_fill_notional"))==exact_decimal(ref.amount)
            and fill["qty"]==ref.qty and _canonical(fill["raw_json"]["kis_response"])==ref.raw
            and attempt["cumulative_filled_qty"]==ref.qty and attempt["authoritative"] is True
            and attempt["attempt_state"]==("FILLED" if ref.qty==physical else "PARTIALLY_FILLED"),"NATIVE_ORIGINAL_READBACK")
        audit=audit_native_sell_amount(dict(order)|{"scope_account":self.account},[dict(fill)],dict(pos),account=self.account)
        need(audit.get("reason") is None and audit.get("qty")==ref.qty and exact_decimal(audit.get("notional"))==exact_decimal(ref.amount),"NATIVE_ORIGINAL_ECON_AUDIT")
        if write.replay:
            need(self._position_econ(c,body)==write.position_econ and self._claim_matrix(c,identity)==write.claim_state,"NATIVE_REPLAY_MUTATED")
        else:
            aggregate=ref.qty+(3 if write.ordinal==2 else 0)
            active=write.attempt if ref.qty<physical else None
            state="SATISFIED" if aggregate==10 else "PARTIALLY_SATISFIED"
            need(self._claim_matrix(c,identity)==(10,aggregate,10-aggregate,active,state)
                and pos["qty"]==write.position_econ[0]-(ref.qty-write.prior_qty),"NATIVE_AGGREGATE")
            result=c.execute(sa.update(receipts).where(receipts.c.digest==ref.digest,receipts.c.scope==self.scope_sha,
                receipts.c.status=="PENDING",receipts.c.order_id.is_(None),receipts.c.attempt_id.is_(None)).values(
                status="APPLIED",order_id=ref.order_id,attempt_id=write.attempt,cumulative=ref.qty,amount=ref.amount))
            need(result.rowcount==1,"NATIVE_RECEIPT_CAS")
        if write.ordinal==2 or c.execute(sa.select(legs.c.action_key).where(legs.c.action_key==identity.action_key)).scalar_one_or_none() is not None:
            leg,legbody=self._leg(c,key=identity.action_key)
            self._second_inventory(c,identity,leg,legbody,before_send=False)
            stable,_,_,_=self._stable_first(c,identity)
            need(stable==leg["prior_sha"],"NATIVE_PRIOR_CHANGED_AFTER")

    def retain_ambiguous(self,runtime,permit,reason):
        # Actual callback was entered, but no exact positive ODNO authority.
        # Cooperating selected CAS only, never original generic release.
        need(type(permit) is Permit and permit.mode is self and permit.used,"AMBIGUOUS_PERMIT")
        s=schema_for_engine(self.engine)
        try:
            with self.engine.begin() as c:
                self._scope_locks(c,permit.identity);self._lock_rows(c,permit.identity,permit.order_id)
                leg,body=self._leg(c,permit.plan)
                arm=rowone(c,sa.select(leg_arms).where(leg_arms.c.action_key==permit.identity.action_key),"AMBIGUOUS_ARM")
                need(arm["token"]==permit.token and arm["leg_sha"]==leg["body_sha"] and arm["state"]=="POSSIBLE_SEND","AMBIGUOUS_ARM_BIND")
                row=self._second_inventory(c,permit.identity,leg,body,before_send=True)
                need(row["status"]=="CREATED" and _digest(row["request_json"])==body["request_sha"]
                    and row["client_order_key"]==permit.plan.client and row["kis_odno"] is None and row["submitted_at"] is None,"AMBIGUOUS_CREATED")
                action=rowone(c,sa.select(s.execution_claims).where(s.execution_claims.c.action_key==permit.identity.action_key),"AMBIGUOUS_ACTION")
                need(action["action_state"]=="UNCERTAIN" and action["active_attempt_id"]==permit.claim.attempt_id,"AMBIGUOUS_ACTIVE")
                result=c.execute(sa.update(s.orders).where(idcol(s.orders.c.order_id,permit.order_id),s.orders.c.status=="CREATED",
                    s.orders.c.client_order_key==permit.plan.client,s.orders.c.kis_odno.is_(None),s.orders.c.submitted_at.is_(None)).values(
                        status="UNRESOLVED_ACK",response_json=dict(rt_cd="UNRESOLVED_ACK",msg_cd="BROKER_SUBMIT_OUTCOME_UNKNOWN",
                        selected_reason=str(reason)[:96],broker_submit=True),submitted_at=sa.func.now(),updated_at=sa.func.now()))
                need(result.rowcount==1,"AMBIGUOUS_CAS")
            return True
        except Exception:
            # Original active UNCERTAIN/POSSIBLE_SEND already durable.
            return False

    def capture_ack(self,runtime,permit,response):
        # Capture actual returned local fake response immediately at original
        # callback return; no current source reauthorization needed. Raw receipt
        # retained PENDING independently of any later selected writer failure.
        observed_at=datetime.now(timezone.utc).isoformat()
        need(type(permit) is Permit and permit.mode is self and permit.plan.runtime is runtime
            and permit.used and not permit.ack_captured,"ACK_CAPTURE_PERMIT")
        permit.ack_captured=True
        receipt_body=_canonical(response)
        normalized_body=_canonical(json_sanitize(response))
        need(len(receipt_body)<=65536 and len(normalized_body)<=65536,"ACK_CAPTURE_SIZE")
        digest=_ack_digest(self.scope_sha,permit.token,permit.identity.action_key,permit.claim.attempt_id,permit.order_id,permit.plan.client,
            observed_at,receipt_body,normalized_body)
        with self.engine.begin() as c:
            self.writer_budget(c)
            result=c.execute(pg_insert(ack_receipts).values(digest=digest,scope=self.scope_sha,token=permit.token,
                action_key=permit.identity.action_key,attempt_id=permit.claim.attempt_id,order_id=permit.order_id,
                client_key=permit.plan.client,raw_body=receipt_body,normalized_body=normalized_body,observed_at=observed_at,
                status="PENDING").on_conflict_do_nothing(index_elements=[ack_receipts.c.digest]))
            need(result.rowcount==1,"ACK_CAPTURE_DUPLICATE")
        return digest

    def _ack_fault(self,c,point):
        # Explicit isolated fixture actual SQL failure, no arbitrary callback.
        if self.validation_fault==point:c.exec_driver_sql("SELECT 1/0")

    def commit_ack(self,runtime,permit,digest,odno,response,submitted_qty):
        need(type(permit) is Permit and permit.mode is self and permit.plan.runtime is runtime and permit.used and permit.ack_captured
            and type(digest) is str and submitted_qty==7 and type(odno) is str and odno.isascii() and odno.isdigit()
            and len(odno)==10 and int(odno)>0 and type(response) is dict and type(response.get("rt_cd")) is str and response.get("rt_cd")=="0"
            and type(response.get("output")) is dict and response["output"].get("ODNO")==odno
            and all(k not in response or type(response[k]) is str for k in ("msg_cd","msg1")),"SECOND_ACK_SHAPE")
        normalized=json_sanitize(response)
        need(type(normalized) is dict and normalized.get("rt_cd")=="0" and normalized["output"].get("ODNO")==odno,"SECOND_ACK_NORMALIZED_SHAPE")
        s=schema_for_engine(self.engine);repo=runtime.orders_repo._execution_claim_repo
        with self.engine.begin() as c:
            self._scope_locks(c,permit.identity);self._lock_rows(c,permit.identity,permit.order_id)
            leg,body=self._leg(c,permit.plan)
            arm=rowone(c,sa.select(leg_arms).where(leg_arms.c.action_key==permit.identity.action_key),"SECOND_ACK_ARM")
            row=self._second_inventory(c,permit.identity,leg,body,before_send=True)
            raw=rowone(c,sa.select(ack_receipts).where(ack_receipts.c.digest==digest).with_for_update(nowait=True),"SECOND_RAW_ACK")
            need(raw["scope"]==self.scope_sha and raw["token"]==permit.token and raw["action_key"]==permit.identity.action_key
                and raw["attempt_id"]==permit.claim.attempt_id and raw["order_id"]==permit.order_id
                and raw["client_key"]==permit.plan.client and raw["status"]=="PENDING" and raw["broker_odno"] is None
                and raw["raw_body"]==_canonical(response) and raw["normalized_body"]==_canonical(normalized)
                and _receipt_ack_digest(raw)==digest,"SECOND_RAW_ACK_BIND")
            need(c.execute(sa.select(ack_receipts.c.digest).where(ack_receipts.c.scope==self.scope_sha,
                ack_receipts.c.attempt_id==permit.claim.attempt_id,ack_receipts.c.digest!=digest).limit(1)).scalar_one_or_none() is None,"SECOND_ACK_DEBT")
            need(arm["token"]==permit.token and arm["attempt_id"]==permit.claim.attempt_id and arm["leg_sha"]==leg["body_sha"]
                and arm["state"]=="POSSIBLE_SEND" and row["status"]=="CREATED" and row["qty"]==7
                and all(row[k] is None for k in ("kis_odno","broker_order_id","submitted_at","acked_at")),"SECOND_ACK_CREATED")
            need(_aware(row["created_at"])<=_aware(arm["armed_at"])<=_aware(raw["observed_at"])<=datetime.now(timezone.utc),"SECOND_ACK_CHRONOLOGY")
            root,_,_=self._root(c,permit.identity.action_key)
            prior_attempt=rowone(c,sa.select(s.execution_attempts).where(s.execution_attempts.c.attempt_id==root["attempt_id"]),"SECOND_ACK_FIRST_ATTEMPT")
            need((prior_attempt["action_key"],prior_attempt["client_order_key"],prior_attempt["attempt_no"],prior_attempt["requested_qty"],
                prior_attempt["cumulative_filled_qty"],prior_attempt["attempt_state"],prior_attempt["authoritative"])
                ==(permit.identity.action_key,root["client_key"],1,3,3,"FILLED",True),"SECOND_ACK_FIRST_TERMINAL")
            a=rowone(c,sa.select(s.execution_claims).where(s.execution_claims.c.action_key==permit.identity.action_key),"SECOND_ACK_ACTION")
            t=rowone(c,sa.select(s.execution_attempts).where(s.execution_attempts.c.attempt_id==permit.claim.attempt_id),"SECOND_ACK_ATTEMPT")
            need((a["target_qty"],a["filled_qty_before_attempt"],a["active_attempt_id"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["action_state"])
                ==(10,3,permit.claim.attempt_id,None,None,"UNCERTAIN"),"SECOND_ACK_CLAIM")
            need((t["action_key"],t["client_order_key"],t["attempt_no"],t["requested_qty"],t["attempt_state"],t["cumulative_filled_qty"],t["authoritative"])
                ==(permit.identity.action_key,permit.plan.client,2,7,"UNRESOLVED",None,False),"SECOND_ACK_ATTEMPT_STATE")
            # Exact final ordinary original mark_submitted+mark_acked row shape
            # and actual common ACK observation in one selected transaction.
            # Prior/source current truth is not required to retain historical
            # ACK; later selected economics still require immutable prior.
            changed=c.execute(sa.update(s.orders).where(idcol(s.orders.c.order_id,permit.order_id),
                s.orders.c.env=="practice",s.orders.c.client_order_key==permit.plan.client,s.orders.c.status=="CREATED",
                s.orders.c.kis_odno.is_(None),s.orders.c.broker_order_id.is_(None),s.orders.c.submitted_at.is_(None),
                s.orders.c.acked_at.is_(None)).values(status="ACKED",kis_odno=odno,broker_order_id=odno,
                    response_json=normalized,qty=7,submitted_at=sa.func.now(),acked_at=sa.func.now(),updated_at=sa.func.now()))
            need(changed.rowcount==1,"SECOND_ACK_ORDER_CAS")
            self._second_inventory(c,permit.identity,leg,body,before_send=True)
            self._ack_fault(c,"ack_after_order")
            snap=self._record_selected(repo,c,permit.identity,attempt_id=permit.claim.attempt_id,state="ACKED",
                cumulative_filled_qty=None,authoritative=False)
            need(snap.action_state=="IN_FLIGHT" and snap.active_attempt_id==permit.claim.attempt_id and snap.cumulative_filled_qty is None
                and snap.remaining_target_qty is None and snap.target_qty==10,"SECOND_ACK_SNAPSHOT")
            self._ack_fault(c,"ack_after_claim")
            mark=c.execute(sa.update(ack_receipts).where(ack_receipts.c.digest==digest,ack_receipts.c.status=="PENDING",
                ack_receipts.c.broker_odno.is_(None)).values(status="APPLIED",broker_odno=odno))
            need(mark.rowcount==1,"SECOND_ACK_RECEIPT_CAS")
            self._ack_fault(c,"ack_after_receipt")
            saved=rowone(c,sa.select(s.orders).where(idcol(s.orders.c.order_id,permit.order_id)),"SECOND_ACK_READBACK")
            actual_response=saved["response_json"]
            if type(actual_response) is not dict or _canonical(actual_response)!=_canonical(normalized):
                # Exact comparison, never normalize a different persisted
                # representation into an authority. Field-only diagnostics.
                keys=set(actual_response) if type(actual_response) is dict else set()
                expect=set(response)
                print("DA_ATOMIC_ACK_DIFF "+_canonical(dict(actual_type=type(actual_response).__name__,
                    expected_type=type(response).__name__,added=sorted(keys-expect),missing=sorted(expect-keys),
                    changed=sorted(k for k in keys&expect if actual_response[k]!=response[k]))))
                raise SelectedDenied("SECOND_ACK_RESPONSE_READBACK")
            need(saved["status"]=="ACKED" and saved["kis_odno"]==odno and saved["broker_order_id"]==odno
                and saved["submitted_at"] is not None and saved["acked_at"] is not None
                and _aware(raw["observed_at"])<=_aware(saved["submitted_at"])<=_aware(saved["acked_at"]),"SECOND_ACK_READBACK")
            self._second_order_exact(saved,body)
        # Test-only lost return after actual commit, not a real source failure.
        if self.validation_fault=="ack_commit_unknown":raise SelectedDenied("SECOND_ACK_COMMIT_RESULT_UNKNOWN")
        return permit.order_id
