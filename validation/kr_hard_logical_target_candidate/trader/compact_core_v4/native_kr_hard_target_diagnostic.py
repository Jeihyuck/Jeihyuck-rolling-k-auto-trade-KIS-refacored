"""Validation-only immutable logical KR hard-exit target and two native legs.
Exact private isolated fixture, not source/process/broker authentication,
migration, mixed-version deployment or operating authority."""
from dataclasses import dataclass
from datetime import date,datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from threading import get_ident
from uuid import uuid4
import json
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import ExactKRCumulativeSellObservation,canonical_settlement_key,_evidence_id,SettlementConflict
from trader.settlement.schema import applications,evidence
from .decision_events import Scope,Lane,ClockSource,EventKind
from .decision_payload import encode,decode,event_identity
from .durable_decision_inbox import DurableDecisionClaim,IsolatedDurableDecisionInbox
from .kr_pb1_native_proposal import KRProtectionProof,kr_proof_digest
from .kr_ack_evidence import KRSubmitIntent,VerifiedKRAck
from .kr_sell_native_amount import verify_native_kr_book_proof

VERSION="KR_HARD_LOGICAL_TARGET_DIAG_V1"
ACTION="SELL:HARD_STOP:FULL_EXIT"
MAX_PRIOR_RECEIPTS=16
def canonical(x):return json.dumps(x,sort_keys=True,separators=(",",":"),allow_nan=False)
def digest(x):return sha256(canonical(x).encode()).hexdigest()
def sha(x):return type(x) is str and len(x)==64 and all(c in "0123456789abcdef" for c in x)
def stamp(x):
    t=datetime.fromisoformat(x)
    if t.utcoffset() is None:raise ValueError("aware native time")
    return t
class HardTargetDenied(RuntimeError):pass
class HardTargetRollback(RuntimeError):pass
def stable(x):
    if isinstance(x,(datetime,date)):return x.isoformat()
    if isinstance(x,Decimal):return str(x)
    if type(x) is dict:return {k:stable(v) for k,v in x.items()}
    if isinstance(x,(tuple,list)):return [stable(v) for v in x]
    return x
def need(ok,reason="KR_HARD_TARGET_PROOF_UNPROVEN"):
    if not ok:raise HardTargetDenied(reason)

@dataclass
class _Ticket:
    fixture:object
    conn:object
    txn:object
    thread:int
    claim:object
    identity:object
    attempt:str
    client:str
    proof:object
    consumed:bool=False

@dataclass
class _ArmTicket:
    fixture:object
    thread:int
    identity:object
    symbol:str
    attempt:str
    snapshot:str
    intent:object
    deadline:object
    proof_digest:str
    consumed:bool=False

@dataclass
class _Plan:
    fixture:object
    conn:object
    txn:object
    thread:int
    identity:object
    attempt:str
    client:str
    qty:int
    target:int
    ordinal:int
    target_json:str
    leg_json:str
    consumed:bool=False

class _KRHardLogicalTargetFixture:
    """Exact selected runtime only, all ordinary hard exits in this mode."""
    def __init__(self,runtime):
        from .kr_session_runtime import IsolatedKRSessionRuntime
        from .reservation_gateway import IsolatedReservationGateway
        if type(runtime) is not IsolatedKRSessionRuntime:raise ValueError("exact isolated KR runtime")
        g=runtime._gateway;scope=runtime._scope
        if (type(g) is not IsolatedReservationGateway or scope.market!="KR" or g.engine.dialect.name!="postgresql"
                or g.engine.url.host!="127.0.0.1" or g.engine.url.database!="cc_v4_isolated"
                or runtime._inbox.engine is not g.engine or runtime._sell.gateway is not g
                or getattr(g,"_hard_target_fixture",None) is not None or getattr(g.claims,"_hard_target_fixture",None) is not None):
            raise ValueError("private isolated source scope only")
        self.rt=runtime;self.g=g;self.scope=scope;self.account=sha256(scope.account.encode()).hexdigest()
        self.term=runtime._writer_term;self.engine=g.engine;self.outcomes=runtime._sell.outcomes;self.events=runtime._inbox.events
        self.meta=sa.MetaData();self.nonce=uuid4().hex
        self.mode_body=dict(version=VERSION,scope=[scope.market,self.account,scope.epoch,scope.trading_date.isoformat(),self.term],nonce=self.nonce)
        self.mode_key=digest(self.mode_body["scope"]);self.mode=self._table("cc_v4_iso_hard_target_mode","key")
        self.targets=self._table("cc_v4_iso_hard_target","action_key")
        self.legs=sa.Table("cc_v4_iso_hard_target_leg",self.meta,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("action_key",sa.String(64),nullable=False),
            sa.Column("ordinal",sa.Integer,nullable=False),sa.Column("body",sa.JSON,nullable=False),
            sa.Column("digest",sa.String(64),nullable=False),sa.UniqueConstraint("action_key","ordinal"),
            sa.CheckConstraint("ordinal IN (1,2)"))
        self.installed=False
    def _table(self,name,key):
        return sa.Table(name,self.meta,sa.Column(key,sa.String(64),primary_key=True),sa.Column("body",sa.JSON,nullable=False),
            sa.Column("digest",sa.String(64),nullable=False))
    def install(self):
        need(not self.installed and getattr(self.g,"_hard_target_fixture",None) is None)
        with self.engine.begin() as c:
            need(tuple(c.exec_driver_sql("SELECT current_database(),current_user,inet_server_port(),current_setting('server_version_num')").one())[:3]==("cc_v4_isolated","postgres",5432))
            w=self.g._locked(c,self.g.writer,{"market":"KR","account":self.account},"term")
            need(w is not None and (w["epoch"],w["term"])==(self.scope.epoch,self.term))
            # Selected validation requires pristine isolated account economics,
            # no legacy action reinterpretation. Current bound holdings exist.
            for table in (self.g.actions,self.g.attempts,self.g.reservations,self.g.dispatch_journal,
                self.g.ack_bindings,self.g.receipts,self.g.local_no_send,self.g.cancel_proofs,self.outcomes):
                need(c.execute(sa.select(sa.func.count()).select_from(table)).scalar_one()==0,"KR_HARD_TARGET_LEGACY_SCOPE_UNPROVEN")
            self.meta.create_all(c)
            c.exec_driver_sql("""CREATE FUNCTION cc_v4_diag_hard_immutable() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'immutable selected hard target' USING ERRCODE='23514'; END $$""")
            for table in (self.mode,self.targets,self.legs):
                c.exec_driver_sql("CREATE TRIGGER "+table.name+"_immutable BEFORE UPDATE OR DELETE ON "+table.name+
                    " FOR EACH ROW EXECUTE FUNCTION cc_v4_diag_hard_immutable()")
            need(c.execute(self.mode.insert().values(key=self.mode_key,body=self.mode_body,digest=digest(self.mode_body))).rowcount==1)
        self.g._hard_target_fixture=self;self.g.claims._hard_target_fixture=self;self.installed=True
    def recognizes(self,identity):
        return (type(identity) is SemanticActionIdentity and all(type(v) is str for v in (identity.env,identity.market,identity.account_id,identity.strategy_owner,identity.action))
            and identity.env.strip().lower()=="practice" and identity.market.strip().upper()=="KR"
            and identity.account_id.strip()==self.account and identity.strategy_owner.strip().upper()=="PB1"
            and "HARD_STOP" in identity.action.strip().upper())
    def selects(self,identity):
        return (self.recognizes(identity) and identity.env=="practice" and identity.market=="KR" and identity.account_id==self.account
            and identity.strategy_owner=="PB1" and identity.action==ACTION and identity.action_instance is None
            and identity.trading_epoch_id==self.scope.epoch and identity.trade_date==self.scope.trading_date)
    def _mode(self,c):
        need(self.installed and self.g._hard_target_fixture is self and self.g.claims._hard_target_fixture is self
            and c.engine is self.engine and c.dialect.name=="postgresql" and c.in_transaction())
        row=self._one(c,self.mode,self.mode.c.key,self.mode_key)
        need(row is not None and row["body"]==self.mode_body and row["digest"]==digest(self.mode_body))
    @staticmethod
    def _one(c,t,col,val):
        r=c.execute(sa.select(t).where(col==val)).mappings().one_or_none()
        return None if r is None else dict(r)
    @staticmethod
    def _context(obj,c):
        return obj.conn is c and obj.txn is c.get_transaction() and c.in_transaction() and obj.thread==get_ident()
    def handoff_ticket(self,c,claim,identity,attempt,client,proof):
        need(self.selects(identity) and claim.scope==self.scope and c.engine is self.engine and c.in_transaction())
        return _Ticket(self,c,c.get_transaction(),get_ident(),claim,identity,attempt,client,proof)
    def _physical(self,symbol):
        return dict(market="KR",account=self.account,symbol=symbol)
    def arm_ticket(self,runtime,identity,symbol,attempt,snapshot,intent,deadline,row):
        need(runtime is self.rt and self.selects(identity) and row["attempt_id"]==attempt and row["action_key"]==identity.action_key)
        return _ArmTicket(self,get_ident(),identity,symbol,attempt,snapshot,intent,deadline,row["native_kr_proof_digest"])
    def _native(self,proof,identity,symbol,qty):
        need(type(proof) is KRProtectionProof and proof.identity==identity and proof.symbol==symbol and symbol!="122630"
            and proof.reason=="EXIT_HARD_STOP" and proof.stage=="FULL_EXIT" and proof.qty==qty
            and type(proof.holding) is int and type(proof.orderable) is int and type(qty) is int
            and 0<qty==proof.orderable<=proof.holding and proof.contract_sha is None and proof.stage_ledger_digest is None
            and sha(proof.event_id) and sha(proof.event_digest) and sha(proof.policy_digest))
        return proof.payload()
    def _scope_body(self,identity,symbol,payload):
        return dict(mode=self.mode_key,nonce=self.nonce,version=VERSION,account=self.account,epoch=self.scope.epoch,
            date=self.scope.trading_date.isoformat(),writer=self.term,action_key=identity.action_key,
            cycle=identity.lifecycle_id,symbol=symbol,native_lifecycle=payload["native_lifecycle"],portfolio_epoch=payload["portfolio_epoch"])
    def _source(self,inventory,identity,symbol,payload):
        p=inventory["account_source_proof"]
        need(isinstance(p,dict) and inventory["uncertain"] is False and inventory["holding"]==payload["holding"]
            and inventory["orderable"]==payload["orderable"] and p["holding"]==payload["holding"] and p["orderable"]==payload["orderable"]
            and p["market"]=="KR" and p["account"]==self.account and p["symbol"]==symbol and p["epoch"]==self.scope.epoch
            and p["date"]==self.scope.trading_date.isoformat() and p["owner"]=="PB1" and p["lifecycle"]==identity.lifecycle_id
            and p["term"]==self.term and p["snapshot"]==inventory["snapshot_id"] and p["revision"]==inventory["revision"]
            and sha(p["source_digest"]) and sha(p["rows_sha256"]))
        return json.loads(canonical(p))
    def _claimed(self,c,t,proof):
        claim=t.claim;need(type(claim) is DurableDecisionClaim and claim.scope==self.scope and claim.lane is Lane.PB1_PROTECTION
            and claim.identity==proof.event_id and event_identity(claim.item)==claim.identity)
        body,d=encode(claim.item)
        need(d==proof.event_digest and claim.item.event.clock_source is ClockSource.NATIVE_EXCHANGE)
        lane=self._one(c,self.rt._inbox.lanes,self.rt._inbox.lanes.c.key,self.rt._inbox.key(self.scope,claim.lane))
        e=self._one(c,self.events,self.events.c.identity,claim.identity)
        need(lane is not None and lane["term"]==claim.term and e is not None and e["state"]=="CLAIMED"
            and e["token"]==claim.token and e["term"]==claim.term and e["payload"]==body and e["digest"]==d
            and e["lane_key"]==self.rt._inbox.key(self.scope,claim.lane) and e["symbol"]==proof.symbol)
    def _marker(self,c,action_key):
        r=self._one(c,self.targets,self.targets.c.action_key,action_key)
        need(r is not None and sha(r["digest"]) and digest(r["body"])==r["digest"])
        b=r["body"];need(b["action_key"]==action_key and b["mode"]==self.mode_key and b["nonce"]==self.nonce and b["version"]==VERSION)
        return r
    def _leg(self,c,attempt):
        r=self._one(c,self.legs,self.legs.c.attempt_id,attempt)
        need(r is not None and sha(r["digest"]) and digest(r["body"])==r["digest"])
        b=r["body"];need(b["attempt"]==attempt and b["action_key"]==r["action_key"] and b["ordinal"]==r["ordinal"]
            and b["mode"]==self.mode_key and b["nonce"]==self.nonce and b["version"]==VERSION)
        return r
    def _action(self,c,identity,target):
        a=self._one(c,self.g.actions,self.g.actions.c.action_key,identity.action_key)
        need(a is not None and a["env"]=="practice" and a["market"]=="KR" and a["account_id"]==self.account
            and a["trading_epoch_id"]==self.scope.epoch and a["trade_date"]==self.scope.trading_date
            and a["strategy_owner"]=="PB1" and a["lifecycle_id"]==identity.lifecycle_id and a["action"]==ACTION
            and a["action_instance"] is None and a["target_qty"]==target)
        return a
    def _attempts(self,c,key):
        rows=conn_rows(c,sa.select(self.g.attempts).where(self.g.attempts.c.action_key==key).order_by(self.g.attempts.c.attempt_no).limit(3))
        need(len(rows) in (1,2) and [r["attempt_no"] for r in rows]==list(range(1,len(rows)+1)))
        return rows
    def _other_roots(self,c,identity,symbol,action_key=None):
        g=self.g;phys=self._physical(symbol)
        a=g.actions
        clauses=[a.c.market=="KR",a.c.account_id==self.account,a.c.trading_epoch_id==self.scope.epoch,
            a.c.strategy_owner=="PB1",a.c.lifecycle_id==identity.lifecycle_id]
        if action_key is not None:clauses.append(a.c.action_key!=action_key)
        need(c.execute(sa.select(a.c.action_key).where(*clauses).limit(1)).first() is None)
        expr=[g._where(g.reservations,phys)]
        if action_key is not None:expr.append(g.reservations.c.action_key!=action_key)
        need(c.execute(sa.select(g.reservations.c.attempt_id).where(*expr).limit(1)).first() is None)
        buy=g.metadata.tables.get("cc_v4_iso_buy_cash_reservation")
        if buy is not None:need(c.execute(sa.select(buy.c.attempt_id).where(g._where(buy,phys)).limit(1)).first() is None)
    def plan(self,c,t,*,scope,identity,symbol,attempt,client,qty,writer_term,inventory):
        self._mode(c);need(type(t) is _Ticket and t.fixture is self and self._context(t,c) and not t.consumed
            and t.identity==identity and t.attempt==attempt and t.client==client and scope==self.scope and writer_term==self.term
            and self.selects(identity));t.consumed=True
        p=self._native(t.proof,identity,symbol,qty);self._claimed(c,t,t.proof);source=self._source(inventory,identity,symbol,p)
        shared=self._scope_body(identity,symbol,p)
        target=self._one(c,self.targets,self.targets.c.action_key,identity.action_key)
        if target is None:
            self._other_roots(c,identity,symbol)
            # Exact new root must be absent, never upgrade a preexisting action.
            need(self._one(c,self.g.actions,self.g.actions.c.action_key,identity.action_key) is None,"KR_HARD_TARGET_LEGACY_SCOPE_UNPROVEN")
            logical=p["holding"];ordinal=1;prior=None
            target_body=dict(shared,logical_target=logical,initial_attempt=attempt,initial_client=client,
                initial_requested=qty,initial_proof_digest=kr_proof_digest(p),initial_source=source)
        else:
            target=self._marker(c,identity.action_key);target_body=target["body"]
            need(all(target_body[k]==v for k,v in shared.items()))
            logical=target_body["logical_target"];ordinal=2
            a=self._action(c,identity,logical);rows=self._attempts(c,identity.action_key)
            need(len(rows)==1 and a["action_state"]=="PARTIALLY_SATISFIED" and a["active_attempt_id"] is None
                and a["cumulative_filled_qty"]==target_body["initial_requested"] and a["remaining_target_qty"]==logical-a["cumulative_filled_qty"]
                and qty==p["holding"]==p["orderable"]==a["remaining_target_qty"]>0
                and source["source_token"]!=target_body["initial_source"]["source_token"]
                and source["revision"]>target_body["initial_source"]["revision"]
                and stamp(source["observed"])>stamp(target_body["initial_source"]["observed"]),
                "KR_HARD_TARGET_CONTINUATION_UNPROVEN")
            self._other_roots(c,identity,symbol,identity.action_key)
            prior=self._terminal_first(c,identity,symbol,target_body,rows[0])
            need(stamp(source["observed"])>=stamp(prior["ack_received_at"]),"KR_HARD_TARGET_CONTINUATION_UNPROVEN")
        need(type(logical) is int and logical>=qty)
        leg_body=dict(shared,logical_target=logical,target_digest=digest(target_body),ordinal=ordinal,
            attempt=attempt,client=client,requested=qty,holding=p["holding"],orderable=p["orderable"],
            proof_digest=kr_proof_digest(p),event_id=p["event_id"],event_digest=p["event_digest"],source=source,
            prior_digest=None if prior is None else prior["digest"])
        return _Plan(self,c,c.get_transaction(),get_ident(),identity,attempt,client,qty,logical,ordinal,canonical(target_body),canonical(leg_body))
    def consume_acquire(self,c,plan,identity,attempt,client,qty,*,fresh_validation,allow_partial_retry):
        self._mode(c)
        need(type(plan) is _Plan and plan.fixture is self and self._context(plan,c) and not plan.consumed
            and plan.identity==identity and plan.attempt==attempt and plan.client==client and plan.qty==qty and self.selects(identity)
            and fresh_validation is (plan.ordinal==2) and allow_partial_retry is False)
        plan.consumed=True;return plan
    def commit_leg(self,c,plan):
        self._mode(c);need(type(plan) is _Plan and plan.fixture is self and self._context(plan,c) and plan.consumed)
        a=self._action(c,plan.identity,plan.target);t=self._one(c,self.g.attempts,self.g.attempts.c.attempt_id,plan.attempt)
        r=self._one(c,self.g.reservations,self.g.reservations.c.attempt_id,plan.attempt)
        need(a["active_attempt_id"]==plan.attempt and a["action_state"]=="IN_FLIGHT" and t is not None and r is not None
            and t["attempt_no"]==plan.ordinal and t["requested_qty"]==r["requested"]==plan.qty
            and t["action_key"]==r["action_key"]==plan.identity.action_key and t["client_order_key"]==r["client_key"]==plan.client)
        tb=json.loads(plan.target_json);lb=json.loads(plan.leg_json)
        if plan.ordinal==1:
            need(c.execute(self.targets.insert().values(action_key=plan.identity.action_key,body=tb,digest=digest(tb))).rowcount==1)
        else:need(self._marker(c,plan.identity.action_key)["body"]==tb)
        need(c.execute(self.legs.insert().values(attempt_id=plan.attempt,action_key=plan.identity.action_key,ordinal=plan.ordinal,body=lb,digest=digest(lb))).rowcount==1)
    def _linked(self,c,identity,symbol,leg):
        o=self._one(c,self.outcomes,self.outcomes.c.attempt_id,leg["attempt"])
        need(o is not None and o["action_key"]==identity.action_key and o["client_key"]==leg["client"] and o["qty"]==leg["requested"]
            and o["identity"]==leg["event_id"] and o["digest"]==leg["event_digest"]
            and o["native_kr_proof_digest"]==leg["proof_digest"])
        p=o["native_kr_proof"]
        need(type(p) is dict and kr_proof_digest(p)==leg["proof_digest"] and p["kind"]=="KR_PB1_NATIVE_PROTECTION_V2"
            and p["action_key"]==identity.action_key and p["cycle"]==identity.lifecycle_id and p["symbol"]==symbol
            and p["native_lifecycle"]==leg["native_lifecycle"] and p["portfolio_epoch"]==leg["portfolio_epoch"]
            and p["qty"]==leg["requested"] and p["holding"]==leg["holding"] and p["orderable"]==leg["orderable"]
            and p["reason"]=="EXIT_HARD_STOP" and p["stage"]=="FULL_EXIT" and p["event_id"]==o["identity"] and p["event_digest"]==o["digest"]
            and p["contract_sha"] is None and p["stage_ledger_digest"] is None and p["quote_deadline"]==o["native_quote_deadline"])
        e=self._one(c,self.events,self.events.c.identity,o["identity"])
        need(e is not None and e["state"]=="DONE" and e["token"] is None and e["term"] is None and e["digest"]==o["digest"] and e["symbol"]==symbol
            and e["lane_key"]==IsolatedDurableDecisionInbox.key(self.scope,Lane.PB1_PROTECTION))
        item=decode(e["payload"],e["digest"])
        from .native_quote_generation_fence import NativeQuoteGenerationFence
        need(item.event.scope==self.scope and item.event.symbol==symbol and item.event.clock_source is ClockSource.NATIVE_EXCHANGE
            and item.event.kind is EventKind.QUOTE and item.event.source_id=="KR_WS_SHARED" and item.lane is Lane.PB1_PROTECTION
            and encode(item)==(e["payload"],e["digest"]) and event_identity(item)==e["identity"] and o["native_quote_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(
                e["identity"],e["digest"],identity.action_key,leg["attempt"],o["native_quote_deadline"]))
        return p
    def post_handoff(self,c,ticket,clock):
        from .balance_custody_evidence import account_balance_current
        try:
            self._mode(c);need(type(ticket) is _Ticket and ticket.fixture is self and ticket.consumed and self._context(ticket,c))
            ident=ticket.identity;symbol=ticket.proof.symbol;leg=self._leg(c,ticket.attempt)["body"]
            row=c.execute(sa.select(self.g.custody).where(self.g._where(self.g.custody,self._physical(symbol)))).mappings().one_or_none()
            self._linked(c,ident,symbol,leg)
            need(row is not None and row["account_source_proof"]==leg["source"] and row["snapshot_id"]==leg["source"]["snapshot"]
                and account_balance_current(row,self.scope,ident,self.term,clock,conn=c,gateway=self.g))
            observed=stamp(leg["source"]["observed"]);need(observed<=clock()<observed+timedelta(seconds=30))
        except (HardTargetDenied,KeyError,TypeError,ValueError,AttributeError,ArithmeticError) as e:
            raise HardTargetRollback("KR_HARD_TARGET_FINAL_SOURCE_FENCED") from e
    def _journal(self,c,identity,symbol,leg,p):
        j=self._one(c,self.g.dispatch_journal,self.g.dispatch_journal.c.attempt_id,leg["attempt"])
        need(j is not None and j["action_key"]==identity.action_key and j["writer_term"]==self.term
            and j["snapshot_id"]==leg["source"]["snapshot"] and sha(j["token_digest"])
            and j["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
            and type(j["kr_native_intent"]) is dict)
        raw=j["kr_native_intent"];submitted=stamp(raw["submitted_at"])
        expected=KRSubmitIntent(p["portfolio_epoch"],p["order_type"],submitted).freeze(identity=identity,symbol=symbol,
            attempt_id=leg["attempt"],client_key=leg["client"],requested_qty=leg["requested"])
        need(raw==expected and submitted<=stamp(p["quote_deadline"]));return j
    def _history(self,c,identity,symbol,attempt,r=None,*,journal=True):
        self._mode(c);need(self.selects(identity))
        target=self._marker(c,identity.action_key);tb=target["body"];leg=self._leg(c,attempt)["body"]
        need(leg["target_digest"]==target["digest"] and leg["logical_target"]==tb["logical_target"]
            and all(leg[k]==tb[k] for k in ("mode","nonce","version","account","epoch","date","writer","action_key","cycle","symbol","native_lifecycle","portfolio_epoch"))
            and leg["symbol"]==symbol and leg["cycle"]==identity.lifecycle_id)
        a=self._action(c,identity,tb["logical_target"]);rows=self._attempts(c,identity.action_key)
        t=next((x for x in rows if x["attempt_id"]==attempt),None)
        if r is None:r=self._one(c,self.g.reservations,self.g.reservations.c.attempt_id,attempt)
        need(t is not None and r is not None and t["attempt_no"]==leg["ordinal"] and t["requested_qty"]==r["requested"]==leg["requested"]
            and t["action_key"]==r["action_key"]==identity.action_key and t["client_order_key"]==r["client_key"]==leg["client"]
            and all(r[k]==v for k,v in self._physical(symbol).items()) and r["writer_term"]==self.term)
        if leg["ordinal"]==1:
            need(leg["attempt"]==tb["initial_attempt"] and leg["client"]==tb["initial_client"] and leg["requested"]==tb["initial_requested"]
                and leg["proof_digest"]==tb["initial_proof_digest"] and leg["source"]==tb["initial_source"]
                and leg["holding"]==tb["logical_target"] and leg["prior_digest"] is None)
        else:
            need(len(rows)==2 and rows[0]["attempt_id"]==tb["initial_attempt"] and leg["holding"]==leg["orderable"]==leg["requested"]==tb["logical_target"]-tb["initial_requested"]
                and sha(leg["prior_digest"]))
        ids={x["attempt_id"] for x in rows}
        need({x["attempt_id"] for x in conn_rows(c,sa.select(self.g.reservations.c.attempt_id).where(self.g.reservations.c.action_key==identity.action_key).limit(3))}==ids)
        need({x["attempt_id"] for x in conn_rows(c,sa.select(self.outcomes.c.attempt_id).where(self.outcomes.c.action_key==identity.action_key).limit(3))}==ids)
        need({x["attempt_id"] for x in conn_rows(c,sa.select(self.g.dispatch_journal.c.attempt_id).where(self.g.dispatch_journal.c.action_key==identity.action_key).limit(3))}<=ids)
        for table in (self.g.receipts,self.g.ack_bindings):
            need(c.execute(sa.select(table.c.attempt_id).where(self.g._where(table,self._physical(symbol)),~table.c.attempt_id.in_(ids)).limit(1)).first() is None)
        p=self._linked(c,identity,symbol,leg)
        j=self._journal(c,identity,symbol,leg,p) if journal else None
        return tb,leg,a,t,r,p,j,rows
    def _terminal_first(self,c,identity,symbol,tb,t):
        attempt=tb["initial_attempt"];need(t["attempt_id"]==attempt and t["attempt_no"]==1)
        tb2,leg,a,t,r,p,j,rows=self._history(c,identity,symbol,attempt)
        need(tb2==tb and leg["ordinal"]==1 and t["attempt_state"]=="FILLED" and t["authoritative"] is True
            and t["cumulative_filled_qty"]==r["requested"]==r["filled"]==tb["initial_requested"]
            and r["terminal"] is True and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1")
        g=self.g
        for table in (g.cancel_proofs,g.local_no_send):
            need(self._one(c,table,table.c.attempt_id,attempt) is None)
        ack=self._one(c,g.ack_bindings,g.ack_bindings.c.attempt_id,attempt)
        need(ack is not None and all(ack[k]==v for k,v in self._physical(symbol).items()) and ack["side"]=="SELL"
            and ack["trade_date"]==self.scope.trading_date and ack["exchange"]=="KRX" and ack["client_key"]==leg["client"]
            and sha(ack["native_receipt_digest"]) and sha(ack["proof_digest"])
            and stamp(j["kr_native_intent"]["submitted_at"])<=stamp(ack["native_received_at"]))
        receipts=conn_rows(c,sa.select(g.receipts).where(g.receipts.c.attempt_id==attempt).limit(MAX_PRIOR_RECEIPTS+1))
        need(0<len(receipts)<=MAX_PRIOR_RECEIPTS)
        proofs=[];raw_receipts=[];raw_evidence=[];last=None;qty=r["requested"];seen_qty=set()
        for rec in receipts:
            body=rec["body"]
            need(rec["state"]=="APPLIED" and all(rec[k]==v for k,v in self._physical(symbol).items())
                and digest(body)==rec["digest"] and body["attempt_id"]==attempt and body["symbol"]==symbol
                and verify_native_kr_book_proof(rec["native_kr_book_proof"],body=body))
            ident=dict(body["identity"]);ident["trade_date"]=date.fromisoformat(ident["trade_date"])
            need(SemanticActionIdentity(**ident)==identity)
            raw=dict(body["observation"]);raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"])
            raw["execution_price"]=Decimal(raw["execution_price"]);raw["cumulative_notional"]=Decimal(raw["cumulative_notional"])
            obs=ExactKRCumulativeSellObservation(**raw)
            need(obs.env=="practice" and obs.market=="KR" and obs.account_scope==self.account and obs.trading_epoch_id==self.scope.epoch
                and obs.strategy_owner=="PB1" and obs.position_cycle_id==identity.lifecycle_id and obs.client_order_key==leg["client"]
                and obs.broker_order_no==ack["broker_order_no"] and obs.broker_trade_date==self.scope.trading_date
                and obs.exchange=="KRX" and obs.side=="SELL" and obs.currency=="KRW" and obs.requested_qty==qty
                and type(obs.cumulative_qty) is int and 0<obs.cumulative_qty<=qty and obs.cumulative_qty not in seen_qty)
            seen_qty.add(obs.cumulative_qty);key=canonical_settlement_key(obs);eid=_evidence_id(obs)
            ev=self._one(c,evidence,evidence.c.evidence_id,eid)
            need(ev is not None and ev["settlement_key"]==key and ev["evidence_digest"]==obs.evidence_digest
                and ev["confirmed_cumulative_qty"]==obs.cumulative_qty and ev["broker_order_no"]==obs.broker_order_no
                and ev["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL" and ev["execution_price"]==obs.execution_price and ev["execution_qty"]==obs.execution_qty
                and all(ev[x]==getattr(obs,x) for x in ("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")))
            proofs.append([obs.cumulative_qty,str(int(obs.cumulative_notional)),rec["digest"],eid]);raw_receipts.append(rec);raw_evidence.append(ev)
            if obs.cumulative_qty==qty:last=(obs,key,eid,rec)
        need(last is not None);obs,key,eid,rec=last
        app=self._one(c,applications,applications.c.settlement_key,key)
        need(app is not None and app["last_evidence_id"]==eid and app["requested_qty"]==app["priced_qty"]==app["applied_qty"]==qty
            and app["applied_notional"]==obs.cumulative_notional and app["price_status"]=="CONFIRMED" and app["settlement_status"]=="SETTLED"
            and all(app[x]==getattr(obs,x) for x in ("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")))
        proofs.sort(key=lambda x:x[0]);need(all(int(x[1])<int(y[1]) for x,y in zip(proofs,proofs[1:])))
        match_fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key")
        inventory_app=conn_rows(c,sa.select(applications).where(*(applications.c[f]==getattr(obs,f) for f in match_fields)).limit(2))
        inventory_ev=conn_rows(c,sa.select(evidence).where(*(evidence.c[f]==getattr(obs,f) for f in match_fields)).limit(MAX_PRIOR_RECEIPTS+1))
        need(len(inventory_app)==1 and inventory_app[0]==app and len(inventory_ev)==len(raw_evidence)
            and {x["evidence_id"] for x in inventory_ev}=={x["evidence_id"] for x in raw_evidence})
        outcome=self._one(c,self.outcomes,self.outcomes.c.attempt_id,attempt)
        event=self._one(c,self.events,self.events.c.identity,leg["event_id"])
        need(outcome is not None and event is not None)
        # PB1 retains original book/row digest and stable fields, not the raw
        # ACK response or exact fill observation clock. ACK time is a lower
        # bound only; the actual prior terminal economics are proved above.
        return dict(digest=digest(stable([tb,leg,ack,j,t,r,outcome,event,app,sorted(raw_receipts,key=lambda x:x["digest"]),
            sorted(raw_evidence,key=lambda x:x["evidence_id"]),proofs])),ack_received_at=ack["native_received_at"])
    def current_leg(self,c,identity,symbol,attempt,custody,*,final,arm_ticket=None,native_intent=None):
        if not self.recognizes(identity):return True
        try:
            tb,leg,a,t,r,p,j,rows=self._history(c,identity,symbol,attempt,journal=final)
            need(custody["account_source_proof"]==leg["source"] and custody["snapshot_id"]==leg["source"]["snapshot"]
                and custody["revision"]==leg["source"]["revision"] and custody["holding"]==leg["holding"]
                and custody["orderable"]==leg["orderable"] and custody["uncertain"] is False
                and a["active_attempt_id"]==attempt and t["attempt_state"]==("UNRESOLVED" if final else "CREATED")
                and t["cumulative_filled_qty"] is None and t["authoritative"] is False and r["filled"]==0 and r["terminal"] is False and r["native_economics_mode"] is None)
            expected=(None,None) if final or leg["ordinal"]==2 else (0,tb["logical_target"])
            need(a["action_state"]==("UNCERTAIN" if final else "IN_FLIGHT") and (a["cumulative_filled_qty"],a["remaining_target_qty"])==expected)
            for table in (self.g.cancel_proofs,self.g.local_no_send,self.g.ack_bindings):need(self._one(c,table,table.c.attempt_id,attempt) is None)
            need(c.execute(sa.select(self.g.receipts.c.digest).where(self.g.receipts.c.attempt_id==attempt).limit(1)).first() is None)
            for table in (applications,evidence):
                need(c.execute(sa.select(table.c.settlement_key).where(table.c.market=="KR",table.c.account_scope==self.account,
                    table.c.trading_epoch_id==self.scope.epoch,table.c.client_order_key==leg["client"]).limit(1)).first() is None)
            if final:need(j["status"]=="POSSIBLE_SEND")
            else:
                # Reservation schema lacks snapshot; exact original current custody and private runtime ticket establish the intended args.
                need(type(arm_ticket) is _ArmTicket and arm_ticket.fixture is self and arm_ticket.thread==get_ident() and not arm_ticket.consumed
                    and arm_ticket.identity==identity and arm_ticket.symbol==symbol and arm_ticket.attempt==attempt and arm_ticket.snapshot==custody["snapshot_id"]
                    and arm_ticket.proof_digest==leg["proof_digest"] and type(arm_ticket.intent) is KRSubmitIntent
                    and arm_ticket.intent.portfolio_epoch_id==p["portfolio_epoch"] and arm_ticket.intent.order_type==p["order_type"]
                    and arm_ticket.deadline==stamp(p["quote_deadline"]) and arm_ticket.intent.submitted_at<=arm_ticket.deadline
                    and native_intent==arm_ticket.intent.freeze(identity=identity,symbol=symbol,attempt_id=attempt,client_key=r["client_key"],requested_qty=r["requested"]))
                arm_ticket.consumed=True
            if leg["ordinal"]==2:
                prior=self._terminal_first(c,identity,symbol,tb,rows[0])
                need(prior["digest"]==leg["prior_digest"] and a["filled_qty_before_attempt"]==tb["initial_requested"])
            else:need(len(rows)==1 and a["filled_qty_before_attempt"]==0)
            return True
        except (HardTargetDenied,KeyError,ValueError,TypeError,AttributeError,ArithmeticError):return False
    def ack_history(self,c,identity,symbol,attempt,r,verified):
        if not self.recognizes(identity):return
        try:
            tb,leg,a,t,r,p,j,rows=self._history(c,identity,symbol,attempt,r)
            need(type(verified) is VerifiedKRAck and verified.intent==j["kr_native_intent"] and verified.dispatch_token_digest==j["token_digest"])
        except (HardTargetDenied,KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as e:
            raise SettlementConflict("KR_HARD_TARGET_ACK_UNPROVEN") from e
    def receipt_history(self,c,identity,symbol,attempt,r,native_proof,body):
        if not self.recognizes(identity):return
        try:
            self._history(c,identity,symbol,attempt,r)
            need(type(native_proof) is dict and verify_native_kr_book_proof(native_proof,body=body))
        except (HardTargetDenied,KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as e:
            raise SettlementConflict("KR_HARD_TARGET_RECEIPT_UNPROVEN") from e
    def _own_receipt_observation(self,rec,identity,symbol,attempt,leg,ack):
        body=rec["body"]
        need(all(rec[k]==v for k,v in self._physical(symbol).items()) and rec["attempt_id"]==attempt
            and digest(body)==rec["digest"] and body["attempt_id"]==attempt and body["symbol"]==symbol
            and verify_native_kr_book_proof(rec["native_kr_book_proof"],body=body))
        ident=dict(body["identity"]);ident["trade_date"]=date.fromisoformat(ident["trade_date"])
        need(SemanticActionIdentity(**ident)==identity)
        raw=dict(body["observation"]);raw["broker_trade_date"]=date.fromisoformat(raw["broker_trade_date"])
        raw["execution_price"]=Decimal(raw["execution_price"]);raw["cumulative_notional"]=Decimal(raw["cumulative_notional"])
        o=ExactKRCumulativeSellObservation(**raw)
        need(o.env=="practice" and o.market=="KR" and o.account_scope==self.account and o.trading_epoch_id==self.scope.epoch
            and o.strategy_owner=="PB1" and o.position_cycle_id==identity.lifecycle_id and o.client_order_key==leg["client"]
            and o.broker_order_no==ack["broker_order_no"] and o.broker_trade_date==self.scope.trading_date
            and o.exchange=="KRX" and o.side=="SELL" and o.currency=="KRW" and o.requested_qty==leg["requested"]
            and type(o.cumulative_qty) is int and 0<o.cumulative_qty<=o.requested_qty)
        return o
    def _exact_evidence(self,c,o):
        key=canonical_settlement_key(o);eid=_evidence_id(o);ev=self._one(c,evidence,evidence.c.evidence_id,eid)
        need(ev is not None and ev["settlement_key"]==key and ev["evidence_digest"]==o.evidence_digest
            and ev["confirmed_cumulative_qty"]==o.cumulative_qty and ev["broker_order_no"]==o.broker_order_no
            and ev["evidence_type"]=="KIS_ORDER_CUMULATIVE_ACTUAL" and ev["execution_price"]==o.execution_price and ev["execution_qty"]==o.execution_qty
            and all(ev[x]==getattr(o,x) for x in ("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")))
        return eid
    def _exact_application(self,row,o,eid):
        need(row is not None and row["settlement_key"]==canonical_settlement_key(o) and row["last_evidence_id"]==eid
            and row["requested_qty"]==o.requested_qty and row["priced_qty"]==row["applied_qty"]==o.cumulative_qty
            and row["applied_notional"]==o.cumulative_notional and row["price_status"]=="CONFIRMED"
            and row["settlement_status"]==("SETTLED" if o.cumulative_qty==o.requested_qty else "PARTIALLY_SETTLED")
            and all(row[x]==getattr(o,x) for x in ("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")))
    def _own_ack(self,c,identity,symbol,attempt,leg,j):
        ack=self._one(c,self.g.ack_bindings,self.g.ack_bindings.c.attempt_id,attempt)
        need(ack is not None and all(ack[k]==v for k,v in self._physical(symbol).items()) and ack["side"]=="SELL"
            and ack["trade_date"]==self.scope.trading_date and ack["exchange"]=="KRX" and ack["client_key"]==leg["client"]
            and sha(ack["native_receipt_digest"]) and sha(ack["proof_digest"])
            and stamp(j["kr_native_intent"]["submitted_at"])<=stamp(ack["native_received_at"]))
        return ack
    def receipt_projection(self,c,identity,symbol,attempt,r,obs,decision,receipt,insertions):
        # Called under original writer/custody locks, after original exact
        # application's INSERT/lock and NEW evidence INSERT on same transaction.
        # No synthetic application placeholder, split-commit or novel no-op replay.
        try:
            tb,leg,a,t,r,p,j,rows=self._history(c,identity,symbol,attempt,r)
            app_count,ev_count,row,new_eid=insertions;old=r["filled"]
            base=0 if leg["ordinal"]==1 else tb["initial_requested"]
            need(type(app_count) is int and type(ev_count) is int and ev_count==1 and app_count==(1 if old==0 else 0))
            need(type(obs) is ExactKRCumulativeSellObservation and type(old) is int and 0<=old<obs.cumulative_qty<=leg["requested"]
                and r["terminal"] is False and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1"
                and a["active_attempt_id"]==attempt and a["filled_qty_before_attempt"]==base
                and (a["cumulative_filled_qty"],a["remaining_target_qty"])==(base+old,tb["logical_target"]-base-old)
                and a["action_state"]==("IN_FLIGHT" if old==0 else "PARTIALLY_SATISFIED")
                and t["attempt_state"]==("ACKED" if old==0 else "PARTIALLY_FILLED")
                and t["cumulative_filled_qty"]==old and t["authoritative"] is True
                and decision.qty_delta==obs.cumulative_qty-old and decision.priced_qty==obs.cumulative_qty
                and decision.price_status=="CONFIRMED" and new_eid==decision.evidence_id==_evidence_id(obs)
                and decision.settlement_key==canonical_settlement_key(obs))
            for table in (self.g.cancel_proofs,self.g.local_no_send):need(self._one(c,table,table.c.attempt_id,attempt) is None)
            ack=self._own_ack(c,identity,symbol,attempt,leg,j)
            receipts=conn_rows(c,sa.select(self.g.receipts).where(self.g.receipts.c.attempt_id==attempt).limit(MAX_PRIOR_RECEIPTS+1))
            need(0<len(receipts)<=MAX_PRIOR_RECEIPTS)
            prior=[];seen=set();new=None
            for rec in receipts:
                o=self._own_receipt_observation(rec,identity,symbol,attempt,leg,ack);eid=self._exact_evidence(c,o)
                need(o.cumulative_qty not in seen);seen.add(o.cumulative_qty)
                if rec["digest"]==receipt["digest"]:
                    need(rec==receipt and rec["state"]=="PENDING" and o==obs and eid==new_eid)
                    new=rec
                else:
                    need(rec["state"]=="APPLIED" and o.cumulative_qty<=old and eid!=new_eid)
                    prior.append((o,eid))
            need(new is not None)
            prior.sort(key=lambda pair:pair[0].cumulative_qty)
            need(all(x[0].cumulative_notional<y[0].cumulative_notional for x,y in zip(prior,prior[1:])))
            match=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key")
            app_rows=conn_rows(c,sa.select(applications).where(*(applications.c[f]==getattr(obs,f) for f in match)).limit(2))
            ev_rows=conn_rows(c,sa.select(evidence).where(*(evidence.c[f]==getattr(obs,f) for f in match)).limit(MAX_PRIOR_RECEIPTS+1))
            need(len(app_rows)==1 and app_rows[0]==row and len(ev_rows)==len(prior)+1
                and {x["evidence_id"] for x in ev_rows}=={new_eid}|{eid for _,eid in prior})
            if old==0:
                need(not prior and row["applied_qty"]==row["priced_qty"]==0 and row["applied_notional"]==0
                    and row["price_status"]=="PRICE_PENDING" and row["settlement_status"]=="QUANTITY_PENDING"
                    and row["last_evidence_id"] is None and decision.notional_delta==obs.cumulative_notional)
            else:
                need(bool(prior) and prior[-1][0].cumulative_qty==old)
                o,eid=prior[-1];self._exact_application(row,o,eid)
                need(obs.cumulative_notional>o.cumulative_notional and decision.notional_delta==obs.cumulative_notional-o.cumulative_notional)
        except (HardTargetDenied,KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as e:
            raise SettlementConflict("KR_HARD_TARGET_INSERTION_UNPROVEN") from e
    def finalize_projection(self,c,identity,symbol,attempt,r,obs,receipt):
        try:
            tb,leg,a,t,r,p,j,rows=self._history(c,identity,symbol,attempt,r)
            ack=self._own_ack(c,identity,symbol,attempt,leg,j)
            rec=self._one(c,self.g.receipts,self.g.receipts.c.digest,receipt["digest"])
            need(rec==receipt and rec["state"]=="PENDING" and self._own_receipt_observation(rec,identity,symbol,attempt,leg,ack)==obs)
            eid=self._exact_evidence(c,obs);self._exact_application(self._one(c,applications,applications.c.settlement_key,canonical_settlement_key(obs)),obs,eid)
            base=0 if leg["ordinal"]==1 else tb["initial_requested"];total=base+obs.cumulative_qty;full=obs.cumulative_qty==r["requested"]
            need(r["filled"]==obs.cumulative_qty and r["terminal"]==full and t["cumulative_filled_qty"]==obs.cumulative_qty
                and t["attempt_state"]==("FILLED" if full else "PARTIALLY_FILLED") and t["authoritative"] is True
                and a["cumulative_filled_qty"]==total and a["remaining_target_qty"]==tb["logical_target"]-total
                and a["active_attempt_id"]==(None if full else attempt)
                and a["action_state"]==("SATISFIED" if total==tb["logical_target"] else "PARTIALLY_SATISFIED"))
        except (HardTargetDenied,KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as e:
            raise SettlementConflict("KR_HARD_TARGET_FINALIZER_UNPROVEN") from e
    def receipt_base(self,c,identity,symbol,attempt,r):
        if not self.recognizes(identity):return 0
        try:
            tb,leg,a,t,r,p,j,rows=self._history(c,identity,symbol,attempt,r)
            if leg["ordinal"]==1:return 0
            prior=self._terminal_first(c,identity,symbol,tb,rows[0])
            need(prior["digest"]==leg["prior_digest"] and a["filled_qty_before_attempt"]==tb["initial_requested"])
            return tb["initial_requested"]
        except (HardTargetDenied,KeyError,ValueError,TypeError,AttributeError,ArithmeticError) as e:
            raise SettlementConflict("KR_HARD_TARGET_PRIOR_ECONOMICS_UNPROVEN") from e

def conn_rows(c,stmt):return [dict(x) for x in c.execute(stmt).mappings()]
