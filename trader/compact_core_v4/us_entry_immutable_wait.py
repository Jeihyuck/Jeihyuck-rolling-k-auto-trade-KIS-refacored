"""Detached #834 composition only: exact fresh immutable reversal advisory.
No runtime consumer, no operating source or order authority. This private
helper is called only by isolated validation after actual original callback.
"""
from dataclasses import dataclass
from datetime import datetime,timedelta,date
from hashlib import sha256
from types import MappingProxyType
from zoneinfo import ZoneInfo
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.schema import applications,evidence
from .completed_bars import MINUTE
from .decision_events import ClockSource,Lane
from .decision_payload import encode,_dump,_event
from .durable_decision_inbox import DurableDecisionClaim
from .shared_quotes import QuoteSnapshot
from .us_entry_advisory import evaluate_us_entry_advisory,native_us_rows
from .us_entry_policy import evaluate_us_frozen_entry_policy
from .us_prepared_session import IsolatedPreparedUSSessionRuntime
from .us_entry_expiry import _retire_unlinked_entry

WAIT_REASON="US_NATIVE_ENTRY_IMMUTABLE_REVERSAL_WAIT"
WAIT_RETIRED="US_ENTRY_IMMUTABLE_REVERSAL_NO_ORDER"
WAIT_UNPROVEN="US_ENTRY_IMMUTABLE_REVERSAL_UNPROVEN"
_NY=ZoneInfo("America/New_York")

def wait_table(meta):
    name="cc_v4_iso_us_entry_immutable_reversal_wait"
    if name in meta.tables:return meta.tables[name]
    return sa.Table(name,meta,
        sa.Column("identity",sa.String(64),primary_key=True),
        sa.Column("event_digest",sa.String(64),nullable=False),
        sa.Column("lane_key",sa.String(64),nullable=False),
        sa.Column("symbol",sa.String,nullable=False),
        sa.Column("source_at",sa.String,nullable=False),
        sa.Column("observed_at",sa.String,nullable=False),
        sa.Column("retired_at",sa.String,nullable=False),
        sa.Column("lane_term",sa.Integer,nullable=False),
        sa.Column("writer_term",sa.Integer,nullable=False),
        sa.Column("token_digest",sa.String(64),nullable=False),
        sa.Column("proof_digest",sa.String(64),nullable=False),
        sa.Column("policy_digest",sa.String(64),nullable=False),
        sa.Column("prepared_digest",sa.String(64),nullable=False),
        sa.Column("decision_digest",sa.String(64),nullable=False),
        sa.Column("quote_digest",sa.String(64),nullable=False),
        sa.Column("native_generation",sa.String,nullable=False),
        sa.Column("native_sequence",sa.Integer,nullable=False),
        sa.Column("native_owner_term",sa.Integer,nullable=False),
        sa.Column("native_quote_source_at",sa.String,nullable=False),
        sa.Column("native_quote_observed_at",sa.String,nullable=False))

def _digest(x):return sha256(_dump(x).encode()).hexdigest()

def _complete_window(item,at):
    # Deliberately narrow existing early 30+15 retained history; no inferred
    # hidden prefix, gap, old/corrected/mixed source or future arrival.
    e=item.event;w=item.window
    if (item.lane is not Lane.ENTRY or e.scope.market!="US" or e.symbol=="TQQQ"
            or e.source_id!="KIS_OVERSEAS_1M" or e.clock_source is not ClockSource.NATIVE_EXCHANGE
            or w is None or type(w.count) is not int or not 31<=w.count<=45
            or w.opening_complete is not True or w.coverage_has_gap is not False
            or len(w.opening_bars)!=30 or not w.recent_bars or w.recent_bars[-1]!=item.bar
            or item.bar.start+MINUTE!=e.source_at
            or not timedelta(0)<=at-e.source_at<=timedelta(seconds=15)
            or not e.source_at<=e.observed_at<=at):return False
    bars={}
    for b in (*w.opening_bars,*w.recent_bars):
        if b.start in bars and bars[b.start]!=b:return False
        bars[b.start]=b
        if (b.event.clock_source is not ClockSource.NATIVE_EXCHANGE
                or b.event.source_at!=b.start+MINUTE
                or not b.event.source_at<=b.event.observed_at<=at
                or b.event.scope!=e.scope or b.event.symbol!=e.symbol
                or b.event.source_id!=e.source_id or b.event.generation!=e.generation):return False
    ordered=[bars[x] for x in sorted(bars)]
    start=ordered[0].start.astimezone(_NY)
    if ((start.hour,start.minute,start.second,start.microsecond)!=(9,30,0,0)
            or len(ordered)!=w.count or ordered[-1]!=item.bar
            or any(b.start!=ordered[0].start+i*MINUTE for i,b in enumerate(ordered))
            or any(a.event.sequence>=b.event.sequence for a,b in zip(ordered,ordered[1:]))
            or len(native_us_rows(item,at))!=w.count):return False
    return True

@dataclass(frozen=True)
class _FreshReversalWitness:
    runtime:object
    claim:DurableDecisionClaim
    reservation:object
    table:object
    gate:object
    owner:object
    quote:QuoteSnapshot
    prepared:object
    holdings:object
    initial:datetime
    max_quote_age:timedelta
    policy_at:datetime
    policy_age:timedelta
    policy_digest:str
    decision_digest:str
    quote_digest:str
    def current(self,item,at):
        try:
            rt=self.runtime;e=self.claim.item.event
            if (type(rt) is not IsolatedPreparedUSSessionRuntime or rt._scope!=self.claim.scope
                    or rt.frozen_prep is not self.prepared or rt.verified_workset.holding_proof!=self.holdings
                    or rt.prep_state!="PREP_VERIFIED" or e.symbol not in rt._workset.entry_candidates
                    or item!=self.claim.item or at<self.initial
                    or not timedelta(0)<=at-e.source_at<=timedelta(seconds=15)
                    or not e.source_at<=e.observed_at<=at
                    or not timedelta(0)<=at-self.policy_at<=self.policy_age
                    or not timedelta(0)<=at-self.quote.event.source_at<=self.max_quote_age
                    or not timedelta(0)<=at-self.quote.event.observed_at<=self.max_quote_age):
                return False
            q=rt._native_quote_fence.read_bound_observation(self.gate,self.owner,e.symbol,now=at,
                max_source_age=self.max_quote_age,max_observed_age=self.max_quote_age,require_two_sided=True)
            return q is not None and q==self.quote
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False
    def extra_conflicts(self,c,account):
        rt=self.runtime;handoff=rt._buy;g=handoff.cash_gate.g;cash=handoff.cash_gate
        ident=self.reservation["identity"];attempt=self.reservation["attempt_id"];client=self.reservation["client_order_key"]
        physical=dict(market="US",account=account,symbol=self.claim.item.event.symbol)
        row=c.execute(sa.select(g.custody).where(g._where(g.custody,physical))).mappings().one_or_none()
        if (row is None or row["snapshot_id"]!=self.reservation["custody_snapshot_id"] or row["uncertain"] is not False
                or type(row["holding"]) is not int or type(row["orderable"]) is not int
                or row["holding"]!=0 or row["orderable"]!=0):return True
        binds=c.execute(sa.select(g.binding.c.owner,g.binding.c.lifecycle).where(
            g._where(g.binding,{**physical,"epoch":self.claim.scope.epoch}))).all()
        if binds!=[("US_STANDARD",ident.lifecycle_id)]:return True
        def exists(t,*where):return sa.exists(sa.select(sa.literal(1)).select_from(t).where(*where))
        out=rt._sell.outcomes
        checks=[exists(self.table,self.table.c.identity==self.claim.identity),
            exists(out,sa.or_(out.c.identity==self.claim.identity,out.c.attempt_id==attempt,out.c.action_key==ident.action_key,out.c.client_key==client)),
            exists(cash.reserved,cash.reserved.c.client_key==client),exists(g.reservations,g.reservations.c.client_key==client),
            exists(g.cancel_proofs,g.cancel_proofs.c.attempt_id==attempt),
            exists(g.local_no_send,sa.or_(g.local_no_send.c.action_key==ident.action_key,g.local_no_send.c.client_key==client)),
            exists(cash.cash_refreshes,cash.cash_refreshes.c.attempt_id==attempt),
            exists(cash.slot_claims,cash.slot_claims.c.attempt_id==attempt)]
        for t in (applications,evidence):
            checks.append(exists(t,t.c.market=="US",t.c.account_scope==account,
                sa.or_(t.c.client_order_key==client,t.c.position_cycle_id==ident.lifecycle_id)))
        r=g.receipts
        checks.append(exists(r,r.c.market=="US",r.c.account==account,
            r.c.body["observation"]["client_order_key"].as_string()==client))
        # Existing #834 checks current/older unresolved ENTRY and all
        # physical active reservations/receipt debt. Add exact positive
        # semantic alias and conservative malformed same-symbol detection.
        retained=c.execute(sa.select(r.c.body).where(g._where(r,physical)).limit(129)).scalars().all()
        if len(retained)>128:return True
        for body in retained:
            try:
                i=dict(body["identity"]);i["trade_date"]=date.fromisoformat(i["trade_date"])
                if SemanticActionIdentity(**i).action_key==ident.action_key:return True
            except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return True
        return bool(c.execute(sa.select(sa.or_(*checks))).scalar_one())
    def proof(self,base):
        p=dict(base,policy_digest=self.policy_digest,prepared_digest=self.prepared.digest,decision_digest=self.decision_digest,
            quote_digest=self.quote_digest,native_generation=self.owner.generation,native_sequence=self.quote.event.sequence,
            native_owner_term=self.owner.term,native_quote_source_at=self.quote.event.source_at.isoformat(),
            native_quote_observed_at=self.quote.event.observed_at.isoformat())
        p["proof_digest"]=_digest(["US_FRESH_IMMUTABLE_REVERSAL_UNLINKED_ADVISORY_V1",p])
        return p

def _qualify_actual_wait(runtime,claim,original_result,policy_call,policy_result,timing_call,timing_result,reservation,table):
    """Validation factory only: actual original evaluator capture required.
    No caller-supplied true bit is used as an original typed WAIT proof."""
    try:
        if (type(runtime) is not IsolatedPreparedUSSessionRuntime or type(claim) is not DurableDecisionClaim
                or original_result.status!="US_NATIVE_ENTRY_NOT_READY" or runtime._gateway.engine.dialect.name!="postgresql"
                or runtime.prep_state!="PREP_VERIFIED" or claim.scope!=runtime._scope
                or claim.item.event.symbol not in runtime._workset.entry_candidates
                or runtime.frozen_prep is None or table.metadata is not runtime._inbox.metadata):return None
        reason,pdigest,admission=policy_result
        if (reason!="US_NATIVE_POLICY_ADVISORY_ALLOWED" or not isinstance(pdigest,str) or len(pdigest)!=64
                or admission is None or policy_call["prep_lock"]!=runtime.frozen_prep.selection.entry_lock
                or policy_call["atr_selection"]!=runtime.frozen_prep.selection
                or policy_call["holdings"]!=runtime.verified_workset.holding_proof
                or policy_call["scope"]!=claim.scope or policy_call["symbol"]!=claim.item.event.symbol
                or policy_call["final_qty"]!=reservation["qty"]
                or policy_call["style"]!="ENTRY_PULLBACK" or timing_call["style"]!="ENTRY_PULLBACK"
                or policy_call["now"]!=timing_call["now"]
                or evaluate_us_frozen_entry_policy(**policy_call)!=policy_result):return None
        item=claim.item;q=timing_call["quote"];at=timing_call["now"];age=timing_call["max_quote_age"]
        if (type(q) is not QuoteSnapshot or q.event.clock_source is not ClockSource.NATIVE_EXCHANGE
                or q.event.scope!=claim.scope or q.event.symbol!=item.event.symbol or type(age) is not timedelta
                or not timedelta(0)<age<=timedelta(seconds=15)
                or q!=reservation["quote"] or timing_call["verified_quote_owner"] is not True or not _complete_window(item,at)
                or timing_result["state"]!="WAIT" or timing_result["reason"]!="reversal_not_confirmed"
                or timing_result["broker_authorized"] is not False
                or evaluate_us_entry_advisory(item,**timing_call)!=timing_result):return None
        ident=reservation["identity"]
        if (type(ident) is not SemanticActionIdentity or ident.action_instance is not None
                or ident.strategy_owner!="US_STANDARD" or ident.action!="ENTRY"
                or type(reservation["writer_term"]) is not int or reservation["writer_term"]!=runtime._writer_term
                or reservation["verified_fresh_cash"] is not True
                or not isinstance(reservation["custody_snapshot_id"],str) or not reservation["custody_snapshot_id"]):return None
        selected=MappingProxyType({k:reservation[k] for k in ("identity","attempt_id","client_order_key","custody_snapshot_id")})
        f=runtime._native_quote_fence
        with f._guard:
            if f._bound is None:return None
            gate,owner=f._bound
        witness=_FreshReversalWitness(runtime,claim,selected,table,gate,owner,q,runtime.frozen_prep,policy_call["holdings"],
            at,age,policy_call["snapshot_at"],policy_call["max_snapshot_age"],pdigest,_digest(timing_result),
            _digest([_event(q.event),str(q.last),str(q.bid),str(q.ask)]))
        return witness if witness.current(item,runtime._gate.clock()) else None
    except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return None

def _retire_qualified_wait(witness):
    if type(witness) is not _FreshReversalWitness:return None
    rt=witness.runtime
    return _retire_unlinked_entry(rt._buy,rt._scope,term=witness.claim.term,writer_term=rt._writer_term,
        claim=witness.claim,reservation=witness.reservation,_fresh=witness)
