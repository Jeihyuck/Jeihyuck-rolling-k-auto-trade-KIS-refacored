"""Validation-only dedicated US_STANDARD TP1 native claim fixture.

Original target remains common immutable audit, never itself authority.
Exact source/entry/custody and original priority are revalidated at the
same original isolated writer/custody transaction and preIO boundaries.
No product import, actual broker, retrofit, unverified price, retry, policy
activation or process-loss recovery. Current source/risk context survives
only this explicitly selected fixture; losing it fails closed.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass,fields,is_dataclass
from datetime import timedelta,datetime,date
from decimal import Decimal
from enum import Enum
from hashlib import sha256
import json,re
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from .decision_events import Scope,ClockSource,EventKind,Lane
from .decision_payload import _dump,_scope,encode,event_identity,decode
from .durable_decision_inbox import DurableDecisionClaim
from .holding_ownership import HoldingProof
from .native_quote_generation_fence import NativeQuoteGenerationFence
from .ws_owner import ScopedWSOwner,WSOwner
from .us_tp1_native_target import AppliedBuyFixture,derive_first_target
from tp1_common_typed_contract_bridge import TypedNativeTargetRegistry
from tp1_common_target_fixture_registry import key_for

ACTION="SELL:TAKE_PROFIT_TP1"
KIND="US_STANDARD_TP1_NATIVE_VALIDATION_V1"
AGE=timedelta(seconds=5)

def _hash(text):return sha256(text.encode()).hexdigest()
def _sha(x):return type(x) is str and len(x)==64 and all(c in "0123456789abcdef" for c in x)
def _text(x):return type(x) is str and bool(x) and x==x.strip()
def _check(x,why):
    if not x:raise ValueError("US_STANDARD_TP1_FIXTURE:"+why)

def _fixture_value(x):
    """Exact retained typed fixture input digest; no repr, no opaque object."""
    if x is None or type(x) in (str,bool,int,float):return x
    if type(x) is Decimal:return ["Decimal",str(x)]
    if type(x) is datetime:return ["datetime",x.isoformat()]
    if type(x) is date:return ["date",x.isoformat()]
    if type(x) is timedelta:return ["timedelta",x.days,x.seconds,x.microseconds]
    if isinstance(x,Enum):return ["enum",type(x).__module__,type(x).__qualname__,_fixture_value(x.value)]
    if type(x) is dict:
        _check(all(type(k) is str for k in x),"exact fixture mapping")
        return ["dict",{k:_fixture_value(v) for k,v in x.items()}]
    if type(x) in (list,tuple):return [type(x).__name__,[_fixture_value(v) for v in x]]
    if type(x) in (set,frozenset):return [type(x).__name__,sorted((_fixture_value(v) for v in x),key=_dump)]
    if is_dataclass(x):return ["dataclass",type(x).__module__,type(x).__qualname__,
                               {f.name:_fixture_value(getattr(x,f.name)) for f in fields(x)}]
    raise ValueError("unproven fixture context type")

def is_standard_tp1_family(identity):
    """Recognize exact action and obvious stage aliases; do not normalize into permission."""
    if not isinstance(identity,SemanticActionIdentity) or identity.market.strip().upper()!="US" or identity.strategy_owner.strip().upper()!="US_STANDARD":
        return False
    raw=identity.action.strip().upper()
    parts=re.split(r"[^A-Z0-9]+",raw)
    return raw.startswith("SELL") and ("TP1" in parts or "TP01" in parts or "TAKEPROFIT1" in parts
        or any(a=="TP" and b=="1" for a,b in zip(parts,parts[1:])) or raw in ("SELL:TAKE_PROFIT_1","SELL:TAKE_PROFIT_STAGE1"))

def tp1_identity(scope,cycle):
    _check(type(scope) is Scope and scope.market=="US" and _text(cycle),"identity")
    return SemanticActionIdentity("practice",_hash(scope.account),"US",scope.epoch,
           "US_STANDARD",cycle,ACTION,scope.trading_date)

def tp1_client(identity,target_digest):
    _check(is_standard_tp1_family(identity) and identity.action==ACTION and identity.action_instance is None
        and _sha(target_digest),"client identity")
    return "V4_US_STANDARD_TP1:"+identity.action_key+":"+target_digest

@dataclass(frozen=True)
class USStandardTP1Proof:
    scope:Scope
    identity:SemanticActionIdentity
    event_id:str
    event_digest:str
    attempt_id:str
    client_key:str
    qty:int
    body:str
    digest:str
    def valid(self):
        try:
            d=json.loads(self.body)
            return (type(self) is USStandardTP1Proof and self.identity==tp1_identity(self.scope,self.identity.lifecycle_id)
                and self.identity.action_instance is None and self.scope.market=="US"
                and _text(self.attempt_id) and _sha(self.event_id) and _sha(self.event_digest)
                and type(self.qty) is int and self.qty>0 and _sha(self.digest)
                and _dump(d)==self.body and _hash(self.body)==self.digest
                and d["kind"]==KIND and d["scope"]==_scope(self.scope) and d["fixture_only"] is True
                and d["order_authorized"] is False and _text(d["symbol"]) and d["symbol"]!="TQQQ"
                and all(_sha(d[x]) for x in ("legacy_sha","candidate_sha","target_digest","first_event_id","first_event_digest",
                    "original_buy_enrollment","original_buy_receipt","original_buy_action","current_advisory_digest","claim_token_digest","current_context_digest"))
                and d["action_key"]==self.identity.action_key and d["cycle"]==self.identity.lifecycle_id
                and d["attempt_id"]==self.attempt_id and d["client_key"]==self.client_key
                and self.client_key==tp1_client(self.identity,d["target_digest"])
                and d["event_id"]==self.event_id and d["event_digest"]==self.event_digest and d["qty"]==self.qty)
        except (ValueError,TypeError,KeyError,AttributeError):return False
    @property
    def deadline(self):return datetime.fromisoformat(json.loads(self.body)["deadline"])
    @property
    def symbol(self):return json.loads(self.body)["symbol"]

@dataclass(frozen=True)
class FixtureCurrent:
    claim:DurableDecisionClaim
    holdings:HoldingProof
    position:dict
    evidence:dict
    risk:dict
    runner:dict
    prior:object
    now:datetime
    snapshot_id:str
    term:int

class USStandardTP1FixtureRoute:
    def __init__(self,runtime,*,registry,gate,owner,basis,mode,historical_capture=None):
        _check(mode=="ISOLATED_VALIDATION_FAKE_TRANSPORT_ONLY" and type(registry) is TypedNativeTargetRegistry
            and registry.runtime is runtime and registry.g is runtime._gateway and registry.engine is runtime._gateway.engine
            and type(runtime._native_quote_fence) is NativeQuoteGenerationFence and type(gate) is ScopedWSOwner
            and type(owner) is WSOwner and owner.scope==runtime._scope and _text(basis),"explicit exact fixture")
        self.runtime=runtime;self.registry=registry;self.g=runtime._gateway
        self.fence=runtime._native_quote_fence;self.gate=gate;self.owner=owner;self.basis=basis
        _check(historical_capture is None or callable(historical_capture),"explicit historical fixture capture")
        self._historical_capture=historical_capture
        self.second=None;self.third=None;self._contexts={};self._inside=ContextVar("tp1_native_fixture_gateway_invocation",default=None)

    def configure_second_fixture(self,authority):
        from .us_standard_tp1_second_fixture import USStandardTP1SecondFixture
        if type(authority) is not USStandardTP1SecondFixture or authority.parent is not self or self.second not in (None,authority):
            return False
        self.second=authority;return True

    def configure_third_fixture(self,authority):
        from .us_standard_tp1_third_fixture import USStandardTP1ThirdFixture
        if type(authority) is not USStandardTP1ThirdFixture or authority.parent is not self or self.third not in (None,authority):
            return False
        self.third=authority;return True

    def selected_action_allowed(self,identity,symbol):
        # Explicit configured candidate scope: no arbitrary generic stage
        # label can masquerade as a second TP1. Other legacy scratch cycles
        # remain as before; no production/after-process-loss closure claim.
        buy=self.registry.buy_identity
        if (identity.market,identity.account_id,identity.strategy_owner,identity.lifecycle_id,symbol)!=(
            buy.market,buy.account_id,buy.strategy_owner,buy.lifecycle_id,self.registry.buy_symbol):return True
        from .us_runner_stage_ledger import is_runner_action
        return (identity.action==ACTION and identity.action_instance is None or is_runner_action(identity)
                or identity.action in ("SELL:HARD_STOP_FULL_EXIT","SELL:SOFT_STOP_LOSS","SELL:PERSISTENT_SOFT_STOP_FULL_EXIT")
                    and identity.action_instance is None)

    def _one(self,c,t,where):
        return c.execute(sa.select(t).where(self.g._where(t,where))).mappings().one_or_none()

    def _read(self,c,scope,sym,cycle):
        # Common's exact original terminal BUY projection and retained
        # classifier target proof. No separate table or alternate authority.
        key=key_for(scope,sym,cycle)
        en,buy=self.registry._native_projection(c,key)
        _check(en is not None and buy is not None and buy.order_authorized is False
            and buy.verified_applied_qty is not None and buy.verified_applied_notional is not None,
            "original typed terminal BUY")
        row=self._one(c,self.registry.targets,key)
        _check(row is not None,"no first target")
        target=self.registry._verified_target(c,row,key,en)
        _check(target is not None and target.order_authorized is False,"exact first target audit")
        binding=json.loads(buy.binding_json);data=json.loads(target.body)
        _check(data["key"]==key and data["symbol"]==sym and data["decision_epoch"]==scope.epoch
            and buy.context.identity.trading_epoch_id==scope.epoch
            and buy.context.identity.lifecycle_id==cycle and data["contract_sha"]==buy.candidate_sha==binding["candidate_sha"]
            and data["holding"]==buy.verified_applied_qty and type(data["target_qty"]) is int and data["target_qty"]>0,
            "initial same-epoch frozen positive target")
        return target,data,buy,binding

    def _quote_current(self,ctx,now):
        q=ctx.claim.item.quote;event=ctx.claim.item.event
        return (event.kind is EventKind.QUOTE and event.clock_source is ClockSource.NATIVE_EXCHANGE
            and event.source_id=="US_WS_COLLECTOR" and event.generation==self.owner.generation
            and event.scope==self.owner.scope and event.source_at<=event.observed_at<=now
            and now-event.source_at<=AGE and now-event.observed_at<=AGE and q is not None
            and self.fence.read_bound_observation(self.gate,self.owner,event.symbol,now=now,
                max_source_age=AGE,max_observed_age=AGE,require_two_sided=True,require_exchange_clock=True)==q)

    def _current_advisory(self,ctx,buy,binding,now):
        aid=buy.context.identity;symbol=ctx.claim.item.event.symbol
        applied=AppliedBuyFixture(buy.verified_applied_qty,buy.verified_applied_notional,buy.receipt_digest,
           aid.account_id,symbol,aid.lifecycle_id,self.basis,buy.price_basis)
        return derive_first_target(binding,item=ctx.claim.item,holdings=ctx.holdings,now=now,
            applied_buy=applied,prior=ctx.prior,position=ctx.position,evidence=ctx.evidence,risk=ctx.risk,
            runner=ctx.runner,stage_clear=True,current_native_quote_proven=self._quote_current(ctx,now))

    def _capture_historical_context(self,c,ctx,data):
        if self._historical_capture is None:return None
        from copy import deepcopy
        old_ctx=_dump(_fixture_value(ctx));old_data=_dump(data)
        sc=ctx.claim.scope;key=dict(market="US",account=_hash(sc.account));sym=data["symbol"];g=self.g
        _check(c.engine is g.engine and c.in_transaction(),"same actual original historical stage connection")
        writer=self._one(c,g.writer,key);custody=self._one(c,g.custody,dict(**key,symbol=sym))
        binding=self._one(c,g.binding,dict(**key,epoch=sc.epoch,owner="US_STANDARD",lifecycle=data["cycle"]))
        poll=self._one(c,g.balance_poll_state,key)
        _check(writer is not None and custody is not None and binding is not None and poll is not None
            and writer["epoch"]==sc.epoch and writer["term"]==ctx.term and binding["symbol"]==sym
            and custody["snapshot_id"]==ctx.snapshot_id and (custody["holding"],custody["orderable"])==(data["holding"],data["orderable"])
            and custody["uncertain"] is False and ("custody_revision" not in data or data["custody_revision"]==custody["revision"]),
            "exact original stage writer/custody/source")
        result=self._historical_capture(deepcopy(ctx),deepcopy(data),writer=deepcopy(dict(writer)),custody=deepcopy(dict(custody)),
            binding=deepcopy(dict(binding)),poll=deepcopy(dict(poll)))
        _check(type(result) is dict and set(result)=={"body","digest"} and type(result["body"]) is str
            and 0<len(result["body"].encode())<=262144 and _hash(result["body"])==result["digest"]
            and _dump(_fixture_value(ctx))==old_ctx and _dump(data)==old_data,"exact isolated historical context after capture")
        from us_tp1_prospective_history_0102 import validate_live_stage_capture
        _check(validate_live_stage_capture(result,ctx,data,writer=dict(writer),custody=dict(custody),binding=dict(binding),poll=dict(poll),owner=self.owner) is True,
            "exact original historical stage returned envelope")
        return result

    def _build(self,c,ctx,attempt_id):
        claim=ctx.claim;item=claim.item;event=item.event;sym=event.symbol;scope=claim.scope
        _check(type(claim) is DurableDecisionClaim and claim.lane is Lane.PB1_PROTECTION
            and claim.scope==item.event.scope==self.runtime._scope and event_identity(item)==claim.identity
            and _text(attempt_id) and _text(ctx.snapshot_id) and type(ctx.term) is int and ctx.term==claim.term
            and self._quote_current(ctx,ctx.now),"current exact claimed exchange quote")
        rows=[h for h in ctx.holdings.proven if h.symbol==sym]
        _check(len(rows)==1 and rows[0].owner=="US_STANDARD" and sym!="TQQQ","ordinary held owner")
        holding=rows[0];cycle=holding.cycle_id;identity=tp1_identity(scope,cycle)
        target,d,buy,binding=self._read(c,scope,sym,cycle)
        qty=d["target_qty"]
        _check(holding.quantity==buy.verified_applied_qty and 0<qty<=holding.orderable<=holding.quantity,
            "entire frozen target fits current initial custody; no retry/partial clamp")
        current=self._current_advisory(ctx,buy,binding,ctx.now)
        _check(current is not None and current["contract_sha"]==d["contract_sha"],"current TP threshold or original higher priority")
        event_digest=encode(item)[1];deadline=min(event.source_at,event.observed_at)+AGE
        client=tp1_client(identity,target.digest)
        data=dict(kind=KIND,scope=_scope(scope),symbol=sym,cycle=cycle,action_key=identity.action_key,
            attempt_id=attempt_id,client_key=client,qty=qty,holding=holding.quantity,orderable=holding.orderable,
            snapshot_id=ctx.snapshot_id,term=ctx.term,legacy_sha=binding["legacy_sha"],candidate_sha=binding["candidate_sha"],
            native_lifecycle=binding["candidate_lifecycle_id"],portfolio_epoch=binding["candidate_portfolio_epoch_id"],
            target_digest=target.digest,first_event_id=d["event_id"],first_event_digest=d["event_digest"],
            first_decision_price=d["decision_price"],original_buy_enrollment=buy.enrollment_digest,
            original_buy_receipt=buy.receipt_digest,original_buy_action=buy.context.identity.action_key,
            current_advisory_digest=current["classifier_digest"],current_context_digest=_hash(_dump(_fixture_value(ctx))),
            current_bid=str(item.quote.bid),current_ask=str(item.quote.ask),
            event_id=claim.identity,event_digest=event_digest,claim_token_digest=_hash(claim.token),
            source_generation=event.generation,source_sequence=event.sequence,decision_at=ctx.now.isoformat(),
            deadline=deadline.isoformat(),fixture_only=True,order_authorized=False)
        if self._historical_capture is not None:data["historical_source"]=self._capture_historical_context(c,ctx,data)
        body=_dump(data)
        proof=USStandardTP1Proof(scope,identity,claim.identity,event_digest,attempt_id,client,qty,body,_hash(body))
        _check(proof.valid(),"canonical proof")
        return proof,buy

    def prepare(self,claim,*,holdings,position,evidence,risk_witness,runner_evidence,prior,attempt_id,
                writer_term,custody_snapshot_id,verified_fresh_custody):
        _check(verified_fresh_custody is True and writer_term==self.runtime._writer_term,
               "original custody/term witness")
        now=self.runtime._gate.clock()
        ctx=FixtureCurrent(claim,deepcopy(holdings),deepcopy(position),deepcopy(evidence),deepcopy(risk_witness),
                           deepcopy(runner_evidence),deepcopy(prior),now,custody_snapshot_id,writer_term)
        with self.g.engine.connect() as c:proof,_=self._build(c,ctx,attempt_id)
        self._contexts[proof.event_id]=ctx
        return proof

    @contextmanager
    def handoff(self,c,proof):
        _check(self._inside.get() is None and c.engine is self.g.engine and c.in_transaction()
               and proof.event_id in self._contexts,"exact private same transaction")
        token=self._inside.set((c,proof))
        try:yield
        finally:self._inside.reset(token)

    def _history(self,c,proof,buy,*,own):
        d=json.loads(proof.body);identity=proof.identity;physical=dict(market="US",account=identity.account_id,symbol=d["symbol"])
        a=self.g.actions;t=self.g.attempts;r=self.g.reservations
        b=self.g.binding
        owners=c.execute(sa.select(b.c.owner,b.c.lifecycle).where(self.g._where(b,dict(**physical,epoch=identity.trading_epoch_id))).limit(2)).all()
        if owners!=[("US_STANDARD",identity.lifecycle_id)]:return False
        keys=c.execute(sa.select(a.c.action_key).where(a.c.market=="US",a.c.account_id==identity.account_id,
                a.c.strategy_owner=="US_STANDARD",a.c.lifecycle_id==identity.lifecycle_id).limit(3)).scalars().all()
        allowed={buy.context.identity.action_key}|({identity.action_key} if own else set())
        if set(keys)!=allowed or len(keys)!=len(allowed):return False
        anchors=c.execute(sa.select(t.c.attempt_id,t.c.action_key,t.c.client_order_key).where(
            sa.or_(t.c.attempt_id==proof.attempt_id,t.c.action_key==identity.action_key,
                   t.c.client_order_key==proof.client_key)).limit(2)).all()
        if anchors!=([(proof.attempt_id,identity.action_key,proof.client_key)] if own else []):return False
        journal=self.g.dispatch_journal
        journals=c.execute(sa.select(journal).where(sa.or_(journal.c.attempt_id==proof.attempt_id,
                     journal.c.action_key==identity.action_key)).limit(2)).mappings().all()
        if journals:
            if not own or len(journals)!=1:return False
            j=journals[0]
            if (j["attempt_id"]!=proof.attempt_id or j["action_key"]!=identity.action_key
                or j["writer_term"]!=d["term"] or j["snapshot_id"]!=d["snapshot_id"]
                or j["status"]!="POSSIBLE_SEND"):return False
        typed=self.g.us_standard_tp1_proofs
        proofs=c.execute(sa.select(typed).where(sa.or_(typed.c.attempt_id==proof.attempt_id,
             sa.and_(typed.c.market=="US",typed.c.account==identity.account_id,typed.c.cycle==identity.lifecycle_id))).limit(2)).mappings().all()
        if own:
            if len(proofs)!=1 or proofs[0]["attempt_id"]!=proof.attempt_id or proofs[0]["proof_digest"]!=proof.digest:return False
        elif proofs:return False
        reservations=c.execute(sa.select(r).where(self.g._where(r,physical)).limit(2)).mappings().all()
        if own:
            if len(reservations)!=1:return False
            res=reservations[0]
            if (res["attempt_id"]!=proof.attempt_id or res["action_key"]!=identity.action_key
                or res["client_key"]!=proof.client_key or res["requested"]!=proof.qty or res["filled"]!=0
                or res["terminal"] is not False or res["writer_term"]!=d["term"]):return False
            act=self._one(c,a,dict(action_key=identity.action_key));attempt=self._one(c,t,dict(attempt_id=proof.attempt_id))
            if (act is None or attempt is None or act["target_qty"]!=proof.qty
                or act["active_attempt_id"]!=proof.attempt_id or act["action"]!=ACTION or act["action_instance"] is not None
                or act["cumulative_filled_qty"] not in (None,0) or act["action_state"] not in ("IN_FLIGHT","UNCERTAIN")
                or attempt["action_key"]!=identity.action_key or attempt["client_order_key"]!=proof.client_key
                or attempt["requested_qty"]!=proof.qty or attempt["attempt_no"]!=1
                or attempt["attempt_state"] not in ("CREATED","UNRESOLVED") or attempt["cumulative_filled_qty"] not in (None,0)):return False
        elif reservations:return False
        # Exact original BUY is only historical physical order. Before a
        # first stage send even own ACK/fill/cancel evidence is prohibited.
        for table in (self.runtime._cash_gate.reserved,self.g.ack_bindings,self.g.receipts):
            if c.execute(sa.select(table.c.attempt_id).where(self.g._where(table,physical),
                   table.c.attempt_id!=buy.context.attempt_id).limit(1)).first() is not None:return False
        if c.execute(sa.select(self.g.cancel_proofs.c.attempt_id).where(
                   self.g.cancel_proofs.c.attempt_id==proof.attempt_id).limit(1)).first() is not None:return False
        return True

    def _validate(self,c,proof,inventory,*,own,ctx=None):
        ctx=self._contexts.get(proof.event_id) if ctx is None else ctx;d=json.loads(proof.body)
        if (ctx is None or not proof.valid() or inventory["uncertain"] is not False
             or inventory["snapshot_id"]!=d["snapshot_id"]
             or (inventory["holding"],inventory["orderable"])!=(d["holding"],d["orderable"])):return False
        expected,buy=self._build(c,ctx,proof.attempt_id)
        if expected!=proof or not self._history(c,proof,buy,own=own):return False
        now=self.runtime._gate.clock()
        if not ctx.now<=now<=proof.deadline:return False
        binding=json.loads(buy.binding_json)
        if self._current_advisory(ctx,buy,binding,now) is None:return False
        ev=self._one(c,self.runtime._inbox.events,dict(identity=proof.event_id))
        if ev is None or (ev["payload"],ev["digest"])!=encode(ctx.claim.item):return False
        if not own:return ev["state"]=="CLAIMED" and ev["token"]==ctx.claim.token and ev["term"]==ctx.term
        outcome=self._one(c,self.runtime._sell.outcomes,dict(identity=proof.event_id))
        if outcome is None or ev["state"]!="DONE":return False
        return all(outcome[k]==v for k,v in dict(attempt_id=proof.attempt_id,client_key=proof.client_key,
            action_key=proof.identity.action_key,qty=proof.qty,digest=proof.event_digest,
            native_quote_deadline=proof.deadline.isoformat(),
            native_quote_deadline_digest=NativeQuoteGenerationFence.deadline_digest(proof.event_id,proof.event_digest,
                proof.identity.action_key,proof.attempt_id,proof.deadline.isoformat())).items())

    def validate_reservation(self,c,proof,inventory):
        try:
            from .us_standard_tp1_second_fixture import USStandardTP1SecondProof,USStandardTP1SecondFixture
            if self._inside.get()!=(c,proof):return False
            from .us_standard_tp1_third_fixture import USStandardTP1ThirdProof,USStandardTP1ThirdFixture
            if type(proof) is USStandardTP1ThirdProof:
                return type(self.third) is USStandardTP1ThirdFixture and self.third.verify_reservation(c,proof,inventory)
            if type(proof) is USStandardTP1SecondProof:
                return type(self.second) is USStandardTP1SecondFixture and self.second.verify_reservation(c,proof,inventory)
            return type(proof) is USStandardTP1Proof and self._validate(c,proof,inventory,own=False)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return False

    def _stored(self,c,identity,attempt):
        row=self._one(c,self.g.us_standard_tp1_proofs,dict(attempt_id=attempt))
        if row is None:return None
        d=json.loads(row["payload"]);ctx=self._contexts.get(d["event_id"])
        if ctx is None:return None
        proof=USStandardTP1Proof(ctx.claim.scope,identity,d["event_id"],d["event_digest"],attempt,d["client_key"],
                               d["qty"],row["payload"],row["proof_digest"])
        if (not proof.valid() or row["market"]!="US" or row["account"]!=identity.account_id or row["cycle"]!=identity.lifecycle_id
            or row["stage"]!="TP1" or d["action_key"]!=identity.action_key):return None
        return proof

    def verify_preio(self,c,identity,attempt,inventory):
        """Return exact verified proof and retained context under writer lock."""
        try:
            proof=self._stored(c,identity,attempt)
            if proof is None and self.second is not None:
                from .us_standard_tp1_second_fixture import USStandardTP1SecondFixture
                linked=self.second.verify_preio(c,identity,attempt,inventory) if type(self.second) is USStandardTP1SecondFixture else None
                if linked is not None:return linked
            if proof is None and self.third is not None:
                from .us_standard_tp1_third_fixture import USStandardTP1ThirdFixture
                return self.third.verify_preio(c,identity,attempt,inventory) if type(self.third) is USStandardTP1ThirdFixture else None
            ctx=None if proof is None else self._contexts.get(proof.event_id)
            if proof is not None and ctx is not None and self._validate(c,proof,inventory,own=True,ctx=ctx):
                return (proof,ctx)
            return None
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return None

    def final_source_current(self,link):
        """Pure in-process final check: absolutely no SQL after original fences."""
        try:
            proof,ctx=link;now=self.runtime._gate.clock()
            return (proof.valid() and ctx.claim.identity==proof.event_id and ctx.now<=now<=proof.deadline
                    and self._quote_current(ctx,now))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def handoff_source_current(self,proof):
        try:
            now=self.runtime._gate.clock()
            from .us_standard_tp1_second_fixture import USStandardTP1SecondProof
            from .us_standard_tp1_third_fixture import USStandardTP1ThirdProof
            if type(proof) in (USStandardTP1SecondProof,USStandardTP1ThirdProof):
                observed=datetime.fromisoformat(json.loads(proof.body)["account_source_observed_at"])
                if not observed<=now<observed+timedelta(seconds=30):return False
            return self._quote_current(self._contexts[proof.event_id],now)
        except (ValueError,TypeError,KeyError,AttributeError):return False
