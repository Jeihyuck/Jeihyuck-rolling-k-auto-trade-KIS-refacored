"""Validation-only typed US_STANDARD TP1 ordinal3 exact remainder1.

Separate proof/marker from immutable first and actual second. No generic retry,
fourth leg, source authentication, real order, product/default, stage flag.
"""
from dataclasses import dataclass
from copy import deepcopy
from contextvars import ContextVar
from datetime import date,datetime,timedelta
from decimal import Decimal
import json
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence as settlement_evidence
from trader.us.data_provider import normalize_us_order_status_row
from trader.us.utils.order_no import normalize_us_order_no
from .decision_events import Scope,Lane,EventKind,ClockSource
from .decision_payload import _dump,_scope,encode,decode,event_identity
from .durable_decision_inbox import DurableDecisionClaim
from .holding_ownership import HoldingProof
from .native_quote_generation_fence import NativeQuoteGenerationFence
from .us_tp1_native_target import AppliedBuyFixture,_original_clear
from .us_tp1_policy_review import ReviewScope,ReviewContract,verify_review
from .us_standard_tp1_native_fixture import USStandardTP1FixtureRoute,FixtureCurrent,tp1_identity,tp1_client,_hash,_fixture_value,_sha,_text,_check,AGE,ACTION
from .us_standard_tp1_second_fixture import USStandardTP1SecondFixture,USStandardTP1SecondProof
from .original_ack_identity import receipt_ack_matches
from .settlement_inbox import _digest as receipt_digest
from .balance_custody_evidence import account_balance_current
from .cancel_recovery import TerminalCancellationEvidence
from tp1_common_orderless_continuation import (audit_us_native_second_cancelled_terminal_fixture,
    StageActionAudit,ContinuationCustodyAudit,digest as common_digest)
from tp1_common_locked_continuation import _primitive
from us_tp1_completion_audit import USCompletionFixture,MODE as COMPLETE_MODE,ActualFullLeg
from us_tp1_native_cancel_fixture import FakeBook,verify_book,exact_original,exact_terminal_cancel,dg
from tp1_common_terminal2_raw_prefix import Terminal2RawPrefixContext,TERMINAL2_RAW_MODE

KIND3="US_STANDARD_TP1_THIRD_NATIVE_VALIDATION_V1"
MODE3="ISOLATED_ORDINAL3_FINAL_REMAINDER1_FAKE_ONLY_NO_AUTHORITY"

def client3(identity,target,prior_chain):
    _check(_sha(prior_chain),"exact two terminal prefix")
    return tp1_client(identity,target)+":R3:"+prior_chain

@dataclass(frozen=True)
class USStandardTP1ThirdProof:
    scope:Scope
    identity:SemanticActionIdentity
    event_id:str
    event_digest:str
    attempt_id:str
    client_key:str
    qty:int
    body:str
    digest:str
    @property
    def deadline(self):return datetime.fromisoformat(json.loads(self.body)["deadline"])
    @property
    def symbol(self):return json.loads(self.body)["symbol"]
    @property
    def target_digest(self):return json.loads(self.body)["target_digest"]
    def valid(self):
        try:
            d=json.loads(self.body);l1=d["prior_first"];l2=d["prior_second"]
            return (type(self) is USStandardTP1ThirdProof and self.identity==tp1_identity(self.scope,self.identity.lifecycle_id)
                and _text(self.attempt_id) and _sha(self.event_id) and _sha(self.event_digest)
                and type(self.qty) is int and self.qty==1 and _dump(d)==self.body and _hash(self.body)==self.digest
                and d["kind"]==KIND3 and d["scope"]==_scope(self.scope) and d["fixture_only"] is True and d["order_authorized"] is False
                and d["ordinal"]==3 and (d["qty"],d["target_qty"],d["confirmed_prior"],d["initial_holding"],d["holding"],d["orderable"])==(1,3,2,4,2,2)
                and all(type(d[k]) is int for k in ("ordinal","qty","target_qty","confirmed_prior","initial_holding","holding","orderable","term","custody_revision"))
                and d["symbol"]!="TQQQ" and all(_text(d[k]) for k in ("symbol","original_buy_attempt","original_buy_client","snapshot_id")) and d["action_key"]==self.identity.action_key and d["cycle"]==self.identity.lifecycle_id
                and d["attempt_id"]==self.attempt_id and d["client_key"]==self.client_key and d["event_id"]==self.event_id and d["event_digest"]==self.event_digest
                and all(_sha(d[k]) for k in ("target_digest","legacy_sha","candidate_sha","original_buy_enrollment","original_buy_receipt",
                    "original_buy_action","terminal_chain_digest","first_proof_digest","second_proof_digest","prefix_fingerprint","prior_raw_economics_fingerprint","poll_fingerprint",
                    "current_context_digest","claim_token_digest","account_source_digest","original_first_event_row_digest",
                    "original_target_row_digest","original_enrollment_row_digest","original_buy_cash_refresh_digest"))
                and self.client_key==client3(self.identity,d["target_digest"],d["terminal_chain_digest"])
                and (l1["ordinal"],l2["ordinal"],l1["requested_qty"],l1["filled_qty"],l2["requested_qty"],l2["filled_qty"])==(1,2,3,1,2,1)
                and l1["state"]==l2["state"]=="CANCELLED_PARTIAL_FILL" and l1["proof_kind"]=="US_STANDARD_TP1_NATIVE_VALIDATION_V1"
                and l2["proof_kind"]=="US_STANDARD_TP1_CONTINUATION_VALIDATION_V1"
                and l1["stage_proof_digest"]==d["first_proof_digest"] and l2["stage_proof_digest"]==d["second_proof_digest"]
                and l1["target_digest"]==l2["target_digest"]==d["target_digest"] and l1["action_key"]==l2["action_key"]==d["action_key"]
                and len({l1["attempt_id"],l2["attempt_id"],self.attempt_id,d["original_buy_attempt"]})==4
                and len({l1["client_key"],l2["client_key"],self.client_key,d["original_buy_client"]})==4
                and datetime.fromisoformat(l2["terminal_observed_at"])<datetime.fromisoformat(d["event_observed_at"])
                   <=datetime.fromisoformat(d["decision_at"])<=self.deadline)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

@dataclass(frozen=True)
class USStandardTP1ThirdActiveProjection:
    """Only already independently verified exact own third rows, no exclusion
    of arbitrary history. Second terminal verifier appends these actual keys
    to its original closed inventory, never filters global rows out."""
    proof:USStandardTP1ThirdProof
    second_proof:USStandardTP1SecondProof
    phase:str
    action:dict
    rows:tuple
    def exact_rows(self,table,columns):
        return tuple(tuple(row[k] for k in columns) for tab,row in self.rows if tab is table)

class USStandardTP1ThirdFixture:
    def __init__(self,parent,*,second_attempt,second_cancel,mode):
        _check(type(parent) is USStandardTP1FixtureRoute and type(parent.second) is USStandardTP1SecondFixture
            and parent.second.partial_mode is True and mode==MODE3 and _text(second_attempt)
            and type(second_cancel) is TerminalCancellationEvidence and second_cancel.valid(),"explicit actual terminal2 fixture")
        self.parent=parent;self.second=parent.second;self.runtime=parent.runtime;self.g=parent.g
        self.second_attempt=second_attempt;self.second_cancel=second_cancel
        self.source=self.second.source.source_table
        self.audit=USCompletionFixture(self.runtime,parent.registry,self.source,mode=COMPLETE_MODE)
        self._extension_context=ContextVar("tp1_exact_third_prefix_read",default=None)
    def _one(self,c,t,key):return self.parent._one(c,t,key)

    def _locks(self,c,identity,symbol):
        _check(c.engine is self.g.engine and c.in_transaction(),"same original writer connection")
        g=self.g;k=dict(market="US",account=identity.account_id)
        w=g._locked(c,g.writer,k,"term");inv=g._locked(c,g.custody,dict(**k,symbol=symbol),"holding")
        _check(w is not None and inv is not None and w["epoch"]==identity.trading_epoch_id,"same exact writer/custody")
        return w,inv

    def _clean_read(self,c,identity,symbol,term,snapshot):
        w,inv=self._locks(c,identity,symbol);g=self.g
        _check(w["term"]==term and not c.execute(sa.select(g.us_standard_tp1_third_proofs.c.attempt_id).limit(1)).first(),
               "no third marker before typed claim")
        data=self.second.terminal_second(c,identity,self.second_attempt,self.second_cancel)
        _check(data is not None,"actual two terminal cancelled source")
        rr,bb,l1,l2=data
        _check(rr.identity==identity and rr.symbol==symbol and (rr.target_qty,rr.initial_holding,l1.filled_qty,l2.filled_qty)==(3,4,1,1)
            and self.audit.root(c,identity,symbol)==(rr,bb),"exact actual frozen target and two native legs")
        anchor=self.audit._anchor(c,rr,bb)
        p1=dict(self._one(c,g.us_standard_tp1_proofs,dict(attempt_id=l1.attempt_id)))
        p2=dict(self._one(c,g.us_standard_tp1_second_proofs,dict(attempt_id=l2.attempt_id)))
        econ=self.audit._inventory(c,rr,bb,(l1,l2),(p1,p2))
        src,fp=self.audit._source_current(c,rr,2,term,l2.terminal_observed_at,self.runtime._gate.clock,snapshot)
        act=self._one(c,g.actions,dict(action_key=identity.action_key));_check(self.audit._action_exact(act,identity),"exact current action")
        action=StageActionAudit(identity.action_key,act["target_qty"],act["cumulative_filled_qty"],act["remaining_target_qty"],
            act["filled_qty_before_attempt"],act["active_attempt_id"],act["action_state"],act["trade_date"])
        custody=ContinuationCustodyAudit("US",identity.account_id,identity.trading_epoch_id,identity.lifecycle_id,symbol,snapshot,inv["revision"],
            inv["holding"],inv["orderable"],datetime.fromisoformat(inv["account_source_proof"]["observed"]),self.runtime._gate.clock(),timedelta(seconds=30),
            inv["uncertain"],False,True,0,src)
        return rr,bb,(l1,l2),action,custody,self.second.stored(c,identity,l2.attempt_id),(anchor,econ,fp)

    def _signal(self,c,ctx,identity,root,l1,l2,inventory,now):
        target,d,buy,binding=self.parent._read(c,ctx.claim.scope,root.symbol,identity.lifecycle_id)
        p=binding["candidate_payload"];base=binding["base_payload"];scope=ReviewScope(**p["scope"])
        review=ReviewContract(json.dumps(p,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),binding["candidate_sha"])
        applied=AppliedBuyFixture(buy.verified_applied_qty,buy.verified_applied_notional,buy.receipt_digest,
            identity.account_id,root.symbol,identity.lifecycle_id,self.parent.basis,buy.price_basis)
        entry=applied.verified(scope);item=ctx.claim.item;h=[x for x in ctx.holdings.proven if x.symbol==root.symbol]
        _check((root.target_qty,root.initial_holding,l1.filled_qty,l2.filled_qty)==(3,4,1,1)
            and target.digest==root.target_digest and buy.enrollment_digest==root.original_buy_enrollment
            and binding["candidate_sha"]==root.candidate_sha and verify_review(review,base_contract=base,scope=scope) is not None
            and type(ctx.holdings) is HoldingProof and ctx.holdings.account_proven is True and ctx.holdings.scope==item.event.scope
            and not any(x[0] in (root.symbol,"*") for x in ctx.holdings.blocked)
            and len(h)==1 and h[0].owner=="US_STANDARD" and h[0].cycle_id==identity.lifecycle_id
            and (h[0].quantity,h[0].orderable,inventory["holding"],inventory["orderable"])==(2,2,2,2)
            and entry is not None and self.parent._quote_current(ctx,now) and item.event.observed_at>l2.terminal_observed_at
            and 100*(item.quote.bid-entry)>=3*entry
            and _original_clear(item,ctx.holdings,ctx.position,ctx.evidence,ctx.risk,ctx.runner,now,AGE,entry,scope,
                binding["candidate_portfolio_epoch_id"],base),"exact original current threshold/priority; frozen remaining1")
        return 1

    def _prior_fingerprint(self,c,root,buy,l1,l2):
        g=self.g;rt=self.runtime
        ids=(buy.attempt_id,l1.attempt_id,l2.attempt_id);clients=(buy.client_key,l1.client_key,l2.client_key)
        actual=[]
        for table in (g.attempts,g.ack_bindings,g.dispatch_journal,g.reservations,rt._cash_gate.reserved,
                      rt._buy.outcomes,rt._sell.outcomes,g.cancel_proofs,g.receipts,g.us_standard_tp1_proofs,g.us_standard_tp1_second_proofs):
            rows=[dict(r) for r in c.execute(sa.select(table).where(table.c.attempt_id.in_(ids)).limit(65)).mappings().all()]
            _check(len(rows)<65,"bounded exact prior raw inventory")
            actual.append([table.name,sorted(rows,key=lambda r:_dump(_primitive(r)))])
        for table in (applications,settlement_evidence):
            rows=[dict(r) for r in c.execute(sa.select(table).where(table.c.client_order_key.in_(clients)).limit(65)).mappings().all()]
            _check(len(rows)<65,"bounded prior economic inventory")
            actual.append([table.name,sorted(rows,key=lambda r:_dump(_primitive(r)))])
        source=[dict(r) for r in c.execute(sa.select(self.source).where(self.source.c.attempt.in_((l1.attempt_id,l2.attempt_id))).limit(5)).mappings().all()]
        _check(len(source)==4,"exact prior native raw source inventory")
        actual.append([self.source.name,sorted(source,key=lambda r:_dump(_primitive(r)))])
        # Shared stage action intentionally evolves; both prior attempt rows,
        # original BUY action, actual source/terminal receipts and event rows
        # remain immutable and independently verified.
        original_buy=self._one(c,g.actions,dict(action_key=buy.identity.action_key))
        buy_out=self._one(c,rt._buy.outcomes,dict(attempt_id=buy.attempt_id))
        events=[self._one(c,rt._inbox.events,dict(identity=v)) for v in (buy_out["identity"],l1.event_id,l2.event_id,root.first_event_id)]
        _check(original_buy is not None and all(x is not None for x in events),"exact prior event lineage")
        actual.append([dict(original_buy),[dict(x) for x in events]])
        return common_digest(_primitive(actual))

    def _build(self,c,ctx,identity,inventory,attempt):
        sym=ctx.claim.item.event.symbol
        raw=Terminal2RawPrefixContext.bind(c,runtime=self.runtime,registry=self.parent.registry,source_table=self.source,
            identity=identity,symbol=sym,writer_term=ctx.term,snapshot_id=ctx.snapshot_id,mode=TERMINAL2_RAW_MODE)
        before=raw.read()
        _check(before.status=="RAW_TERMINAL2_FINGERPRINT_ONLY" and before.order_authorized is False,
            "independent complete raw inventory before callbacks")
        # Exactly one actual independently verified native terminal2 source
        # read in THIS writer transaction. Common arithmetic consumes these
        # immutable verified objects, not new callbacks or cached authority.
        # A separate independent raw full re-read follows all callbacks.
        exact=self._clean_read(c,identity,sym,ctx.term,ctx.snapshot_id)
        root,buy,legs,action,custody,p2,fp=exact;l1,l2=legs
        result=audit_us_native_second_cancelled_terminal_fixture(root=root,legs=legs,action=action,custody=custody,second_proof=p2,
            verify_root=lambda x:x==root,
            verify_attempt=lambda rr,ll:rr==root and ll==legs[ll.ordinal-1],
            verify_current=lambda rr,ll,aa,cc:(rr,ll,aa,cc)==(root,legs,action,custody),
            verify_actual_second_proof=lambda rr,a,b,p:(rr,a,b,p)==(root,l1,l2,p2))
        _check(result.status=="REMAINDER_AUDIT_ONLY" and (result.confirmed_stage_fill,result.remaining_target,result.diagnostic_qty)==(2,1,1)
            and result.order_authorized is False and result.stage_completed is False,
            "actual exact terminal2 orderless prerequisite, not authority")
        now=self.runtime._gate.clock();qty=self._signal(c,ctx,identity,root,l1,l2,inventory,now)
        src,observed=self.second._account(c,identity,inventory,ctx=ctx,now=now)
        _check(observed>l2.terminal_observed_at and inventory["revision"]>l2.terminal_custody_revision
               and self._one(c,self.g.custody,dict(market="US",account=identity.account_id,symbol=sym))==inventory,
               "current original source after exact terminal2")
        chain=l2.terminal_chain_digest(root);_check(result.terminal_chain_digest==chain,"exact original two-leg terminal chain")
        target,enroll,refresh,firstevent=self.second._root_storage(c,root,buy)
        poll=self._one(c,self.g.balance_poll_state,dict(market="US",account=identity.account_id))
        ev=ctx.claim.item.event;ed=encode(ctx.claim.item)[1];client=client3(identity,root.target_digest,chain)
        d=dict(kind=KIND3,scope=_scope(ctx.claim.scope),symbol=sym,cycle=identity.lifecycle_id,action_key=identity.action_key,
            attempt_id=attempt,client_key=client,ordinal=3,qty=qty,target_qty=3,confirmed_prior=2,initial_holding=4,holding=2,orderable=2,
            snapshot_id=ctx.snapshot_id,custody_revision=inventory["revision"],term=ctx.term,account_source_digest=src,
            account_source_observed_at=observed.isoformat(),target_digest=root.target_digest,legacy_sha=root.legacy_sha,candidate_sha=root.candidate_sha,
            original_buy_enrollment=root.original_buy_enrollment,original_buy_receipt=root.original_buy_receipt,
            original_buy_action=buy.identity.action_key,original_buy_attempt=buy.attempt_id,original_buy_client=buy.client_key,
            original_target_row_digest=target,original_enrollment_row_digest=enroll,original_buy_cash_refresh_digest=refresh,
            original_first_event_row_digest=firstevent,first_proof_digest=l1.stage_proof_digest,second_proof_digest=l2.stage_proof_digest,
            prior_first=l1.payload(),prior_second=l2.payload(),terminal_chain_digest=chain,
            # Historical pre-reserve whole audit includes evolving action/poll;
            # active proof separately re-reads immutable prior raw economics.
            prefix_fingerprint=common_digest(_primitive(fp)),
            prior_raw_economics_fingerprint=self._prior_fingerprint(c,root,buy,l1,l2),
            poll_fingerprint=common_digest(_primitive(dict(poll))),current_context_digest=_hash(_dump(_fixture_value(ctx))),claim_token_digest=_hash(ctx.claim.token),
            event_id=ctx.claim.identity,event_digest=ed,event_observed_at=ev.observed_at.isoformat(),source_generation=ev.generation,source_sequence=ev.sequence,
            current_bid=str(ctx.claim.item.quote.bid),current_ask=str(ctx.claim.item.quote.ask),decision_at=ctx.now.isoformat(),
            deadline=(min(ev.source_at,ev.observed_at)+AGE).isoformat(),fixture_only=True,order_authorized=False)
        if self.parent._historical_capture is not None:d["historical_source"]=self.parent._capture_historical_context(c,ctx,d)
        body=_dump(d);proof=USStandardTP1ThirdProof(ctx.claim.scope,identity,ctx.claim.identity,ed,attempt,client,qty,body,_hash(body))
        _check(proof.valid(),"exact private third proof")
        # No market source callback after this independent complete raw
        # read. It verifies the same locked original inventory, root, native
        # source/evidence, current poll and owner/claim/event are unchanged.
        after=raw.read()
        _check(after==before and after.status=="RAW_TERMINAL2_FINGERPRINT_ONLY" and after.order_authorized is False,
            "independent complete raw inventory changed after native callbacks")
        # Pure current quote and original US source TTL after every SQL.
        final_now=self.runtime._gate.clock()
        _check(ctx.now<=final_now<=proof.deadline and observed<=final_now<observed+timedelta(seconds=30)
            and self.parent._quote_current(ctx,final_now) and self.runtime._gate.allows_item(ctx.claim.item)
            and account_balance_current(inventory,ctx.claim.scope,identity,ctx.term,self.runtime._gate.clock),
            "final pure current source/quote clocks after all SQL")
        return proof

    def prepare(self,claim,*,holdings,position,evidence,risk_witness,runner_evidence,prior,attempt_id,writer_term,custody_snapshot_id,verified_fresh_custody):
        _check(type(claim) is DurableDecisionClaim and claim.lane is Lane.PB1_PROTECTION and claim.scope==self.runtime._scope
            and event_identity(claim.item)==claim.identity and claim.term==writer_term==self.runtime._writer_term
            and verified_fresh_custody is True,"same exact current native claim")
        ctx=FixtureCurrent(claim,deepcopy(holdings),deepcopy(position),deepcopy(evidence),deepcopy(risk_witness),
            deepcopy(runner_evidence),deepcopy(prior),self.runtime._gate.clock(),custody_snapshot_id,writer_term)
        sym=claim.item.event.symbol;held=[h for h in holdings.proven if h.symbol==sym]
        _check(len(held)==1,"exact owned holding");identity=tp1_identity(claim.scope,held[0].cycle_id)
        with self.g.engine.begin() as c:
            w,inv=self._locks(c,identity,sym);proof=self._build(c,ctx,identity,inv,attempt_id)
        self.parent._contexts[proof.event_id]=ctx;return proof

    def verify_reservation(self,c,proof,inventory):
        try:
            ctx=self.parent._contexts.get(proof.event_id);_check(ctx is not None and proof.valid(),"exact retained third context")
            expected=self._build(c,ctx,proof.identity,inventory,proof.attempt_id)
            ev=self._one(c,self.runtime._inbox.events,dict(identity=proof.event_id))
            return expected==proof and ev is not None and (ev["payload"],ev["digest"])==encode(ctx.claim.item) and ev["state"]=="CLAIMED" and ev["token"]==ctx.claim.token and ev["term"]==ctx.term
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return False

    def stored(self,c,identity,attempt):
        row=self._one(c,self.g.us_standard_tp1_third_proofs,dict(attempt_id=attempt))
        if row is None:return None
        d=json.loads(row["payload"]);proof=USStandardTP1ThirdProof(self.runtime._scope,identity,d["event_id"],d["event_digest"],attempt,d["client_key"],d["qty"],row["payload"],row["proof_digest"])
        if (not proof.valid() or row["market"]!="US" or row["account"]!=identity.account_id or row["cycle"]!=identity.lifecycle_id
            or row["stage"]!="TP1" or row["ordinal"]!=3 or row["prior_chain_digest"]!=d["terminal_chain_digest"]):return None
        return proof

    def _project(self,c,proof,phase,*,receipt=None,observation=None):
        i=proof.identity;g=self.g;rt=self.runtime;d=json.loads(proof.body);aid=proof.attempt_id
        w,inv=self._locks(c,i,proof.symbol);terminal=phase=="TERMINAL"
        _check(phase in ("PREIO","RECEIPT","TERMINAL") and w["term"]==d["term"] and self.stored(c,i,aid)==proof,"exact own third marker/writer")
        p2=self.second.stored(c,i,self.second_attempt)
        _check(p2 is not None and p2.digest==d["second_proof_digest"],"exact actual second marker")
        phys=dict(market="US",account=i.account_id,symbol=proof.symbol);key=dict(attempt_id=aid)
        act=self._one(c,g.actions,dict(action_key=i.action_key));t=self._one(c,g.attempts,key);r=self._one(c,g.reservations,key)
        mark=self._one(c,g.us_standard_tp1_third_proofs,key);o=self._one(c,rt._sell.outcomes,dict(identity=proof.event_id))
        e=self._one(c,rt._inbox.events,dict(identity=proof.event_id));j=self._one(c,g.dispatch_journal,key);ack=self._one(c,g.ack_bindings,key)
        _check(all(x is not None for x in (act,t,r,mark,o,e)) and self.audit._action_exact(act,i)
            and act["target_qty"]==3 and act["filled_qty_before_attempt"]==2 and act["active_attempt_id"]==(None if terminal else aid)
            and t["attempt_id"]==r["attempt_id"]==o["attempt_id"]==aid and t["action_key"]==r["action_key"]==o["action_key"]==i.action_key
            and t["attempt_no"]==3 and t["requested_qty"]==r["requested"]==o["qty"]==1
            and t["client_order_key"]==r["client_key"]==o["client_key"]==proof.client_key
            and r["writer_term"]==d["term"] and r["native_economics_mode"] is None and all(r[k]==v for k,v in phys.items())
            and r["filled"]==(1 if terminal else 0) and r["terminal"] is terminal
            and o["identity"]==proof.event_id and o["digest"]==proof.event_digest and o["native_quote_deadline"]==proof.deadline.isoformat()
            and o["native_quote_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(proof.event_id,proof.event_digest,
                    i.action_key,aid,proof.deadline.isoformat())
            and e["state"]=="DONE" and e["token"] is None and e["term"] is None and e["digest"]==proof.event_digest
            and e["symbol"]==proof.symbol and self._one(c,rt._buy.outcomes,dict(identity=proof.event_id)) is None,
            "exact own third linked native claim/event/reservation")
        item=decode(e["payload"],e["digest"])
        _check(event_identity(item)==proof.event_id and encode(item)[1]==proof.event_digest and item.event.scope==proof.scope
            and item.event.kind is EventKind.QUOTE and item.lane is Lane.PB1_PROTECTION and item.event.clock_source is ClockSource.NATIVE_EXCHANGE
            and item.event.symbol==proof.symbol and item.event.generation==d["source_generation"] and item.event.sequence==d["source_sequence"]
            and item.event.observed_at.isoformat()==d["event_observed_at"] and str(item.quote.bid)==d["current_bid"] and str(item.quote.ask)==d["current_ask"],
            "actual original linked own exchange-native event")
        rows=[(g.attempts,dict(t)),(g.reservations,dict(r)),(rt._sell.outcomes,dict(o)),(g.us_standard_tp1_third_proofs,dict(mark))]
        if j is not None:
            _check(j["attempt_id"]==aid and j["action_key"]==i.action_key and j["writer_term"]==d["term"]
                   and j["snapshot_id"]==d["snapshot_id"] and _sha(j["token_digest"]) and j["kr_native_intent"] is None,"exact own journal")
            rows.append((g.dispatch_journal,dict(j)))
        obs=own_receipt=raw=None
        if phase=="PREIO":
            _check(ack is None and t["cumulative_filled_qty"] is None and t["authoritative"] is False
                and act["cumulative_filled_qty"] is None and act["remaining_target_qty"] is None
                and ((j is None and t["attempt_state"]=="CREATED" and act["action_state"]=="IN_FLIGHT")
                     or (j is not None and j["status"]=="POSSIBLE_SEND" and t["attempt_state"]=="UNRESOLVED" and act["action_state"]=="UNCERTAIN")),
                "exact own third preIO matrix")
        else:
            _check(ack is not None and j is not None and j["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
                and ack["attempt_id"]==aid and ack["side"]=="SELL" and ack["client_key"]==proof.client_key
                and ack["trade_date"]==i.trade_date and ack["exchange"]=="NASD" and all(ack[k]==v for k,v in phys.items())
                and t["authoritative"] is True and ((terminal and t["attempt_state"]=="FILLED" and t["cumulative_filled_qty"]==1
                    and act["action_state"]=="SATISFIED" and act["cumulative_filled_qty"]==3 and act["remaining_target_qty"]==0)
                    or (not terminal and t["attempt_state"]=="ACKED" and t["cumulative_filled_qty"]==0
                    and act["action_state"]=="IN_FLIGHT" and act["cumulative_filled_qty"]==2 and act["remaining_target_qty"]==1)),
                "exact own third ACK/full terminal matrix")
            rows.append((g.ack_bindings,dict(ack)))
            all_receipts=c.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id==aid).limit(2)).mappings().all()
            _check(len(all_receipts)==1,"exact one original own third receipt")
            own_receipt=all_receipts[0];body=own_receipt["body"];ob=dict(body["observation"])
            ob["broker_trade_date"]=date.fromisoformat(ob["broker_trade_date"]);ob["execution_price"]=Decimal(ob["execution_price"])
            obs=SettlementObservation(**ob);ident=dict(body["identity"]);ident["trade_date"]=date.fromisoformat(ident["trade_date"])
            _check(own_receipt["state"]==("APPLIED" if terminal else "PENDING") and all(own_receipt[k]==v for k,v in phys.items())
                and body["attempt_id"]==aid and body["symbol"]==proof.symbol and SemanticActionIdentity(**ident)==i
                and receipt_digest(body)==own_receipt["digest"] and (terminal or (receipt is not None and dict(receipt)==dict(own_receipt) and observation==obs))
                and (obs.requested_qty,obs.cumulative_qty,obs.execution_qty)==(1,1,None) and obs.client_order_key==proof.client_key
                and obs.market=="US" and obs.env==i.env and obs.account_scope==i.account_id and obs.strategy_owner==i.strategy_owner
                and obs.trading_epoch_id==i.trading_epoch_id and obs.position_cycle_id==i.lifecycle_id and obs.side=="SELL"
                and obs.currency=="USD" and obs.exchange=="NASD" and obs.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL"
                and obs.broker_order_no==ack["broker_order_no"] and obs.evidence_digest==ack["proof_digest"]
                and receipt_ack_matches(ack,obs) and type(obs.execution_price) is Decimal and obs.execution_price.is_finite() and obs.execution_price>0,
                "exact original own full receipt/ACK/source")
            rows.append((g.receipts,dict(own_receipt)))
            econ_key=canonical_settlement_key(obs);ev_id=_evidence_id(obs)
            ap=self._one(c,applications,dict(settlement_key=econ_key));ee=self._one(c,settlement_evidence,dict(evidence_id=ev_id))
            _check(ap is not None and ee is not None and ap["requested_qty"]==1 and all(ap[k]==ee[k]==getattr(obs,k) for k in
                   ("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency"))
                and ee["settlement_key"]==econ_key and ee["evidence_digest"]==obs.evidence_digest and ee["confirmed_cumulative_qty"]==1
                and ee["execution_price"]==obs.execution_price and ee["execution_qty"] is None and ee["broker_order_no"]==obs.broker_order_no
                and ee["evidence_type"]==obs.evidence_type and ((terminal and (ap["applied_qty"],ap["priced_qty"],ap["applied_notional"],ap["last_evidence_id"],
                    ap["price_status"],ap["settlement_status"])==(1,1,obs.execution_price,ev_id,"CONFIRMED","SETTLED"))
                 or (not terminal and (ap["applied_qty"],ap["priced_qty"],ap["applied_notional"],ap["last_evidence_id"],
                    ap["price_status"],ap["settlement_status"])==(0,0,Decimal(0),None,"PRICE_PENDING","QUANTITY_PENDING"))),
                "exact own fresh provisional applied economics, no inferred delta")
            rows.extend(((applications,dict(ap)),(settlement_evidence,dict(ee))))
            raw=self._one(c,self.source,dict(attempt=aid,kind="THIRD_BOOK"))
            _check(raw is not None and _hash(raw["body"])==raw["digest"],"exact separately retained own full native source")
            rows.append((self.source,dict(raw)))
        if not terminal:
            _check((inv["snapshot_id"],inv["revision"],inv["holding"],inv["orderable"])==(d["snapshot_id"],d["custody_revision"],2,2),
                "exact pre-delta original custody")
        ext=USStandardTP1ThirdActiveProjection(proof,p2,phase,dict(act),tuple(rows))
        return ext,item,obs,own_receipt,raw

    def _own_book(self,c,proof,root,buy,l1,l2,item,obs,raw):
        book=self.second._book(proof.scope,raw);rows=verify_book(book)
        a=self._one(c,self.g.ack_bindings,dict(attempt_id=buy.attempt_id));rec=self._one(c,self.g.receipts,dict(digest=buy.terminal_receipt_digest))
        _check(a is not None and rec is not None and rec["state"]=="APPLIED","exact original BUY raw identity")
        native_ids={normalize_us_order_no(x) for x in (a["broker_order_no"],l1.broker_order_no,l1.cancel.cancel_order_no,
                    l2.broker_order_no,l2.cancel.cancel_order_no,obs.broker_order_no)}
        _check(len(native_ids)==6 and rows is not None and len(rows)==6 and {x["canonical_order_no"] for x in rows}==native_ids,
                "closed complete native BUY+two cancelled parents/children+third")
        br=next(x for x in rows if x["canonical_order_no"]==normalize_us_order_no(a["broker_order_no"]));ob=rec["body"]["observation"]
        _check(br["normalization_result"]=="normalized" and br["broker_operation"]=="ORDER" and br["side"]=="BUY" and br["symbol"]==root.symbol
            and br["exchange"]==a["exchange"]=="NASD" and br["status"]=="FILLED" and all(br[x] is True for x in
                ("requested_qty_present","filled_qty_present","remaining_qty_present","broker_open_qty_present"))
            and (br["requested_qty"],br["filled_qty"],br["broker_open_qty"])==(buy.quantity,buy.quantity,0)
            and ob["requested_qty"]==ob["cumulative_qty"]==buy.quantity and ob["broker_order_no"]==a["broker_order_no"]
            and Decimal(br["raw"]["ft_ccld_unpr3"])*buy.quantity==Decimal(str(br["avg_price"]))*buy.quantity==
                Decimal(ob["execution_price"])*buy.quantity==buy.notional and br["us_trade_date"]==root.identity.trade_date.isoformat()
            and br["order_timestamp_source"]=="KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD" and datetime.fromisoformat(br["submitted_at_utc"])<root.first_event_observed_at,
            "exact fake original BUY economics")
        for leg in (l1,l2):
            _check(exact_terminal_cancel(book,symbol=root.symbol,broker_order_no=leg.broker_order_no,cancel_order_no=leg.cancel.cancel_order_no,
                requested=leg.requested_qty,filled=leg.filled_qty,cancelled=leg.cancel.cancelled,
                price=leg.cumulative_notional/leg.filled_qty,submitted_at=leg.submitted_at) is not None,"exact both prior raw terminal cancels")
        rawrow=next(x for x in rows if x["canonical_order_no"]==normalize_us_order_no(obs.broker_order_no))
        at=datetime.fromisoformat(rawrow["submitted_at_utc"])
        exact=exact_original(book,symbol=root.symbol,broker_order_no=obs.broker_order_no,requested=1,filled=1,open_qty=0,
             price=obs.execution_price,submitted_at=at,status="FILLED")
        _check(exact is not None and l2.terminal_observed_at<item.event.observed_at<=at<book.observed_at<=self.runtime._gate.clock()
            and dg(dict(kind="US_ORIGINAL_NATIVE_THIRD_FULL_FAKE_BOOK_V1",attempt_id=proof.attempt_id,client_key=proof.client_key,
                        book=book.raw_pages_digest,raw=exact["raw"]))==obs.evidence_digest,
            "exact third terminal raw source chronology/economics")
        return at,book

    def _active(self,c,proof,phase,*,receipt=None,observation=None):
        i=proof.identity;d=json.loads(proof.body);g=self.g;rt=self.runtime
        ext,item,obs,rr,raw=self._project(c,proof,phase,receipt=receipt,observation=observation)
        tok=self._extension_context.set((c,ext))
        try:inherited=self.second.terminal_second_extended(c,i,self.second_attempt,self.second_cancel,ext)
        finally:self._extension_context.reset(tok)
        _check(inherited is not None,"exact retained actual previous terminal2 including own scoped extension")
        root,buy,l1,l2=inherited
        _check((root.target_digest,root.legacy_sha,root.candidate_sha,root.original_buy_enrollment,root.original_buy_receipt,buy.identity.action_key,
                buy.attempt_id,buy.client_key,l1.payload(),l2.payload(),l2.terminal_chain_digest(root))==
               (d["target_digest"],d["legacy_sha"],d["candidate_sha"],d["original_buy_enrollment"],d["original_buy_receipt"],d["original_buy_action"],
                d["original_buy_attempt"],d["original_buy_client"],d["prior_first"],d["prior_second"],d["terminal_chain_digest"])
            and self.second._root_storage(c,root,buy)==tuple(d[x] for x in ("original_target_row_digest","original_enrollment_row_digest",
                "original_buy_cash_refresh_digest","original_first_event_row_digest"))
            and self._prior_fingerprint(c,root,buy,l1,l2)==d["prior_raw_economics_fingerprint"],
            "same immutable actual two-leg terminal prefix after all callbacks")
        # Original closed order DONE event inventory; unrelated original
        # NO_ORDER/QUEUED protection events are not economic authority.
        buy_out=self._one(c,rt._buy.outcomes,dict(attempt_id=buy.attempt_id))
        done=c.execute(sa.select(rt._inbox.events.c.identity).where(rt._inbox.events.c.state=="DONE").limit(5)).scalars().all()
        _check(len(done)==4 and set(done)=={buy_out["identity"],l1.event_id,l2.event_id,proof.event_id},"no orphan completed order event")
        full=None
        if phase in ("RECEIPT","TERMINAL"):
            at,book=self._own_book(c,proof,root,buy,l1,l2,item,obs,raw)
            if phase=="TERMINAL":
                j=self._one(c,g.dispatch_journal,dict(attempt_id=proof.attempt_id))
                full=ActualFullLeg(3,proof.attempt_id,proof.client_key,1,1,obs.execution_price,"FILLED",proof.digest,KIND3,
                    proof.event_id,proof.event_digest,item.event.observed_at,at,i.trade_date,"NASD",obs.broker_order_no,
                    obs.evidence_digest,dg(dict(j)),rr["digest"],book.raw_pages_digest,book.observed_at)
        final=self._project(c,proof,phase,receipt=receipt,observation=observation)
        _check(final==(ext,item,obs,rr,raw),"exact own extension/source after all source callbacks")
        return root,buy,l1,l2,full

    def verify_preio(self,c,identity,attempt,inventory):
        try:
            p=self.stored(c,identity,attempt);ctx=None if p is None else self.parent._contexts.get(p.event_id)
            _check(p is not None and ctx is not None,"current third context")
            d=json.loads(p.body);root,buy,l1,l2,_=self._active(c,p,"PREIO")
            _check((inventory["snapshot_id"],inventory["revision"],inventory["holding"],inventory["orderable"])==
                 (d["snapshot_id"],d["custody_revision"],2,2) and inventory["uncertain"] is False
                 and ctx.claim.identity==p.event_id and ctx.claim.scope==p.scope and ctx.claim.term==d["term"]
                 and event_identity(ctx.claim.item)==p.event_id and encode(ctx.claim.item)[1]==p.event_digest
                 and _hash(ctx.claim.token)==d["claim_token_digest"] and _hash(_dump(_fixture_value(ctx)))==d["current_context_digest"],"current exact original source/context")
            now=self.runtime._gate.clock();src,observed=self.second._account(c,identity,inventory,ctx=ctx,now=now)
            _check(src==d["account_source_digest"] and observed.isoformat()==d["account_source_observed_at"]
                and ctx.now<=now<=p.deadline and self._signal(c,ctx,identity,root,l1,l2,inventory,now)==1,"current native threshold/priority")
            _check(self._active(c,p,"PREIO")==(root,buy,l1,l2,None),"final exact original prefix")
            poll=self._one(c,self.g.balance_poll_state,dict(market="US",account=identity.account_id))
            _check(common_digest(_primitive(dict(poll)))==d["poll_fingerprint"] and self._one(c,self.g.custody,
                dict(market="US",account=identity.account_id,symbol=p.symbol))==inventory
                and self.second._account(c,identity,inventory,ctx=ctx,now=self.runtime._gate.clock())==(src,observed),
                "final current source and original poll before pure preIO fences")
            return p,ctx
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,StopIteration,sa.exc.SQLAlchemyError):return None

    def receipt_base(self,c,identity,attempt,receipt,observation,*,first_insert_witness=False):
        try:
            p=self.stored(c,identity,attempt)
            _check(p is not None and first_insert_witness is True,"fresh original app/evidence INSERT1/1")
            root,buy,l1,l2,_=self._active(c,p,"RECEIPT",receipt=receipt,observation=observation)
            _check((l1.filled_qty,l2.filled_qty)==(1,1),"actual exact historical fills")
            return 2
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,StopIteration,sa.exc.SQLAlchemyError):return None

    def completed(self,c,identity,attempt,snapshot):
        """Actual full three-leg economics and fresh residual1 read only."""
        try:
            p=self.stored(c,identity,attempt);_check(p is not None,"exact actual terminal third")
            root,buy,l1,l2,l3=self._active(c,p,"TERMINAL")
            g=self.g;rt=self.runtime;d=json.loads(p.body)
            _check(l3 is not None and sum(x.filled_qty for x in (l1,l2,l3))==root.target_qty==3,"exact cumulative target")
            rows=(dict(self._one(c,g.us_standard_tp1_proofs,dict(attempt_id=l1.attempt_id))),
                  dict(self._one(c,g.us_standard_tp1_second_proofs,dict(attempt_id=l2.attempt_id))),
                  dict(self._one(c,g.us_standard_tp1_third_proofs,dict(attempt_id=l3.attempt_id))))
            anchor=self.audit._anchor(c,root,buy);econ=self.audit._inventory(c,root,buy,(l1,l2,l3),rows)
            source=self.audit._source_current(c,root,1,d["term"],l3.terminal_observed_at,rt._gate.clock,snapshot)
            _check(self._active(c,p,"TERMINAL")==(root,buy,l1,l2,l3) and self.audit._anchor(c,root,buy)==anchor
                and self.audit._inventory(c,root,buy,(l1,l2,l3),rows)==econ
                and self.audit._source_current(c,root,1,d["term"],l3.terminal_observed_at,rt._gate.clock,snapshot)==source,
                "same exact actual terminal three and residual final")
            return dict(status="DONE_CONFIRMED_AUDIT_ONLY",target=3,confirmed=3,remaining=0,holding=1,
                        sell_notional=sum(x.cumulative_notional for x in (l1,l2,l3)),stage_completed=False,order_authorized=False)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,StopIteration,sa.exc.SQLAlchemyError):return None
