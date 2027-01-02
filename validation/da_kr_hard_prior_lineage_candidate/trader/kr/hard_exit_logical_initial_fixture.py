"""Validation-only DA positive initial logical target primitive.

Explicit scratch SQLite fixture attachment; NOT operating authority, a general
retry mechanism, a migration, a generic pre-HTTP release fix, or a second-leg
implementation. Original native reconciliation remains unchanged.
"""
from __future__ import annotations
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict,dataclass
from hashlib import sha256
from pathlib import Path
from threading import get_ident
from uuid import uuid4
import json,os,ipaddress
import sqlalchemy as sa
from trader.db.schema import schema_for_engine
from trader.db.trading_epoch import active_trading_epoch_id
from trader.account_state import get_account_key
from trader.kr.hard_exit_balance_source import HardExitBalanceProof

_ACTION="SELL:HARD_STOP:FULL_EXIT"
_ACTIVE=ContextVar("isolated_da_hard_initial",default=None)
_metadata=sa.MetaData()
roots=sa.Table("validation_da_hard_initial_roots",_metadata,
    sa.Column("action_key",sa.String(64),primary_key=True),
    sa.Column("scope",sa.String(64),nullable=False),
    sa.Column("client_key",sa.String,nullable=False,unique=True),
    sa.Column("attempt_id",sa.String,nullable=False,unique=True),
    sa.Column("target",sa.Integer,nullable=False),
    sa.Column("physical",sa.Integer,nullable=False),
    sa.Column("body",sa.Text,nullable=False),
    sa.Column("body_sha",sa.String(64),nullable=False),
    sa.CheckConstraint("target>physical AND physical>0"))
arms=sa.Table("validation_da_hard_initial_arms",_metadata,
    sa.Column("action_key",sa.String(64),primary_key=True),
    sa.Column("attempt_id",sa.String,nullable=False,unique=True),
    sa.Column("root_sha",sa.String(64),nullable=False),
    sa.Column("token",sa.String,nullable=False,unique=True),
    sa.Column("state",sa.String,nullable=False),
    sa.CheckConstraint("state='POSSIBLE_SEND'"))

def _canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)
def _digest(x):return sha256(_canonical(x).encode("ascii")).hexdigest()
def _scope(identity):
    return (identity.env.strip().lower(),identity.account_id.strip(),identity.market.strip().upper(),
        identity.trading_epoch_id.strip(),identity.strategy_owner.strip().upper(),identity.lifecycle_id.strip())
@dataclass
class _Invocation:
    mode: object
    runtime: object
    proof: HardExitBalanceProof
    client: str
    physical: int
    run_id: str
    nonce: str
    thread: int
    consumed: bool=False
@dataclass(frozen=True)
class _Prepared:
    invocation: object
    conn: object
    txn: object
    key: str
    attempt: str
    body: str
    body_sha: str
    target: int
    physical: int

class SelectedInitial:
    def __init__(self,engine,*,scratch_root,position,account):
        if os.environ.get("DA_HARD_LOGICAL_FIXTURE")!="1" or not str(account).startswith("practice:"):
            raise ValueError("validation scratch only")
        if engine.dialect.name=="sqlite":
            db=Path(str(engine.url.database or "")).resolve()
            if not db.is_relative_to(Path(scratch_root).resolve()) or not db.is_file():raise ValueError("validation scratch SQLite only")
        elif engine.dialect.name=="postgresql":
            u=engine.url
            if (os.environ.get("DA_HARD_LOGICAL_PRIVATE_PG")!="1" or u.host!="127.0.0.1"
                or u.port!=5432 or u.database!="da_hard_logical_isolated" or u.username!="postgres"):
                raise ValueError("validation private PG only")
            with engine.connect() as c:
                c.exec_driver_sql("SET TRANSACTION READ ONLY")
                row=c.exec_driver_sql("SELECT current_database(),current_user,inet_server_addr()::text,inet_server_port(),current_setting('server_version_num'),current_setting('transaction_read_only')").one()
                peer=ipaddress.ip_interface(row[2]).ip
                if row[0]!="da_hard_logical_isolated" or row[1]!="postgres" or row[3]!=5432 or peer.version!=4 or not (peer.is_private or peer.is_loopback):raise ValueError("private PG identity mismatch")
                if not 160000<=int(row[4])<170000 or row[5]!="on":raise ValueError("private PG version/readonly guard")
        else:raise ValueError("validation scratch dialect only")
        self.engine=engine;self.account=account;self.code=str(position["code"])
        self.portfolio=str(position["portfolio_epoch_id"]);self.cycle=str(position["position_cycle_id"])
        self.epoch=str(position["trading_epoch_id"])
        self.scope=("practice",sha256(account.encode("utf-8")).hexdigest(),"KR",self.epoch,"PB1",self.cycle)
        self.scope_sha=_digest((self.scope,self.portfolio,self.code))
        if not self.portfolio or not self.cycle or not self.epoch:raise ValueError("missing scoped position")
        if getattr(engine,"_validation_da_hard_initial",None) is not None:raise ValueError("selected already attached")
        _metadata.create_all(engine)
        engine._validation_da_hard_initial=self

    def recognizes(self,identity):
        # Same canonical scope, hard stop aliases/alternate instances cannot
        # use generic acquire in attached fixture, including on re-open.
        return _scope(identity)==self.scope and identity.action.strip().upper().startswith("SELL:HARD_STOP")

    def _fresh(self,inv):
        e=inv.runtime
        p=e.kis._current_hard_exit_balance_proof(e._balance_snapshot,e._balance_snapshot_source,self.code)
        return (type(p) is HardExitBalanceProof and p==inv.proof and p.account_sha==self.scope[1]
            and e.orders_repo.engine is self.engine and e.env=="practice" and e.STRATEGY_NAME=="pb1_pullback_close"
            and e.intended_live and not e.dry_run and not e.force_block_live and e.order_allowed and e.trading_day
            and str(e.run_id)==inv.run_id and get_account_key(env="practice",kis=e.kis)==self.account
            and p.symbol==self.code and 0<inv.physical==p.orderable<p.holding)

    @contextmanager
    def invocation(self,runtime,proof,client,physical):
        if _ACTIVE.get() is not None or type(proof) is not HardExitBalanceProof or type(physical) is not int:
            raise ValueError("no generic selected invocation")
        inv=_Invocation(self,runtime,proof,client,physical,str(runtime.run_id),uuid4().hex,get_ident())
        if not self._fresh(inv):raise ValueError("unproven exact selected source")
        token=_ACTIVE.set(inv)
        try:yield inv
        finally:_ACTIVE.reset(token)

    def prepare(self,repo,conn,identity,attempt_id,qty,client):
        inv=_ACTIVE.get()
        if (type(inv) is not _Invocation or inv.mode is not self or inv.consumed or inv.thread!=get_ident()
            or repo.engine is not self.engine or conn.engine is not self.engine or not conn.in_transaction()
            or repo.actions.name!="execution_claims" or repo.attempts.name!="execution_attempts"
            or _scope(identity)!=self.scope or identity.action!=_ACTION or identity.action_instance is not None
            or identity.trade_date!=inv.runtime._now_kst.date()
            or qty!=inv.physical or client!=inv.client or not self._fresh(inv)):return None
        inv.consumed=True
        s=schema_for_engine(self.engine);o=s.orders;p=s.positions
        if str(active_trading_epoch_id(conn,env="practice",account_id=self.account,required=True))!=self.epoch:return None
        selected=conn.execute(sa.select(o).where(o.c.env=="practice",o.c.client_order_key==client).with_for_update(nowait=True)).mappings().one_or_none()
        if selected is None:return None
        req=selected["request_json"]
        if type(req) is not dict or any(k in req for k in ("_reconcile_observation","_reconcile_observation_history","_reconcile_observation_legacy")):return None
        if (str(selected["position_cycle_id"])!=self.cycle or str(selected["portfolio_epoch_id"])!=self.portfolio
            or str(selected["trading_epoch_id"])!=self.epoch or str(selected["run_id"])!=inv.run_id
            or selected["strategy"]!="pb1_pullback_close" or selected["code"]!=self.code or selected["market"]!="J"
            or selected["sid"]!=1 or selected["mode"]!=1 or selected["side"]!="SELL" or selected["ord_type"]!="MARKET"
            or selected["status"]!="CREATED" or selected["qty"]!=qty or selected["stage"]!="FULL_EXIT"
            or any(selected[k] is not None for k in ("kis_odno","broker_order_id","submitted_at","acked_at"))
            or req.get("semantic_action")!=_ACTION or req.get("exit_reason")!="EXIT_HARD_STOP"
            or req.get("strategy_owner")!="PB1" or req.get("position_lifecycle_id")!=self.cycle
            or req.get("pre_order_holding_qty")!=inv.proof.holding or req.get("pre_order_orderable_qty")!=qty
            or req.get("requested_qty")!=qty or req.get("submitted_qty")!=qty):return None
        physical=conn.execute(sa.select(p).where(p.c.env=="practice",p.c.strategy=="pb1_pullback_close",
            p.c.sid==1,p.c.mode==1,p.c.code==self.code,p.c.status=="OPEN",p.c.position_cycle_id==self.cycle,
            p.c.portfolio_epoch_id==self.portfolio,p.c.trading_epoch_id==self.epoch).with_for_update(nowait=True)).mappings().one_or_none()
        if physical is None or physical["qty"]!=inv.proof.holding or physical["market"]!="J":return None
        # Never alter an existing original action, original intent or history.
        if conn.execute(sa.select(repo.actions.c.action_key).where(repo.actions.c.action_key==identity.action_key)).scalar_one_or_none() is not None:return None
        if conn.execute(sa.select(roots.c.action_key).where(roots.c.action_key==identity.action_key)).scalar_one_or_none() is not None:return None
        if not self._fresh(inv):return None
        body=dict(kind="VALIDATION_INITIAL_ONLY",scope=self.scope,portfolio=self.portfolio,code=self.code,
            action=identity.action_key,attempt=attempt_id,client=client,order_id=str(selected["order_id"]),
            position_id=str(physical["position_id"]),source=asdict(inv.proof),request_sha=_digest(req),
            target=inv.proof.holding,physical=qty,run_id=inv.run_id,nonce=inv.nonce)
        return _Prepared(inv,conn,conn.get_transaction(),identity.action_key,attempt_id,_canonical(body),_digest(body),inv.proof.holding,qty)

    def created(self,repo,conn,prepared):
        if (type(prepared) is not _Prepared or prepared.conn is not conn or prepared.txn is not conn.get_transaction()
            or prepared.invocation is not _ACTIVE.get() or not self._fresh(prepared.invocation)):raise RuntimeError("selected initial witness lost")
        a=conn.execute(sa.select(repo.actions).where(repo.actions.c.action_key==prepared.key)).mappings().one()
        t=conn.execute(sa.select(repo.attempts).where(repo.attempts.c.attempt_id==prepared.attempt)).mappings().one()
        if (a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],a["active_attempt_id"],a["action_state"])!=(prepared.target,0,prepared.target,prepared.attempt,"IN_FLIGHT"):raise RuntimeError("initial logical action mismatch")
        if (t["action_key"],t["attempt_no"],t["requested_qty"],t["attempt_state"],t["authoritative"],t["cumulative_filled_qty"])!=(prepared.key,1,prepared.physical,"CREATED",False,None):raise RuntimeError("initial physical attempt mismatch")
        conn.execute(sa.insert(roots).values(action_key=prepared.key,scope=self.scope_sha,client_key=prepared.invocation.client,
            attempt_id=prepared.attempt,target=prepared.target,physical=prepared.physical,body=prepared.body,body_sha=prepared.body_sha))

    def arm_positive_fixture(self,repo,identity,claim,inv):
        # Test-only cooperating positive path; not an integrated final veto.
        assert inv is _ACTIVE.get() and inv.consumed and self._fresh(inv) and claim.acquired
        assert self.recognizes(identity) and identity.action==_ACTION and identity.action_instance is None
        with self.engine.begin() as c:
            marker=c.execute(sa.select(roots).where(roots.c.action_key==identity.action_key)).mappings().one()
            assert marker["scope"]==self.scope_sha and marker["client_key"]==inv.client and marker["attempt_id"]==claim.attempt_id
            assert marker["target"]==inv.proof.holding and marker["physical"]==inv.physical
            body=json.loads(marker["body"]);assert _digest(body)==marker["body_sha"] and body["nonce"]==inv.nonce
            assert body["source"]==json.loads(_canonical(asdict(inv.proof))) and self._fresh(inv)
            snap=repo.record_observation(identity,attempt_id=claim.attempt_id,state="UNRESOLVED",
                cumulative_filled_qty=None,authoritative=False,_conn=c)
            assert snap.action_state=="UNCERTAIN" and snap.active_attempt_id==claim.attempt_id
            token=uuid4().hex
            c.execute(sa.insert(arms).values(action_key=identity.action_key,attempt_id=claim.attempt_id,
                root_sha=marker["body_sha"],token=token,state="POSSIBLE_SEND"))
            assert self._fresh(inv)
        return token

    def positive_boundary(self,runtime,proof,identity,claim,token):
        assert runtime.kis._current_hard_exit_balance_proof(runtime._balance_snapshot,runtime._balance_snapshot_source,self.code)==proof
        with self.engine.connect() as c:
            a=c.execute(sa.select(arms).where(arms.c.action_key==identity.action_key)).mappings().one()
            r=c.execute(sa.select(roots).where(roots.c.action_key==identity.action_key)).mappings().one()
            assert a["token"]==token and a["attempt_id"]==claim.attempt_id and a["state"]=="POSSIBLE_SEND" and a["root_sha"]==r["body_sha"]
        return True
