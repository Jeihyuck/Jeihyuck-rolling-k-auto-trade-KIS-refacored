"""Isolated validation-only US_STANDARD TP1 ordinal2 native proof.

The original first target remains immutable and the common terminal audit is
orderless. Only a verified exact same-writer continuation proof can select
the original claim's entire remaining quantity in this fake fixture. No
third leg, no source auth, no product/default/real order. Receipt accounting
has a separate immutable prefix verifier; it never depends on current quote.
"""
from dataclasses import dataclass,asdict
from copy import deepcopy
from datetime import datetime,date,timedelta
from decimal import Decimal
from hashlib import sha256
import json
import sqlalchemy as sa
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementObservation,canonical_settlement_key,_evidence_id
from trader.settlement.schema import applications,evidence as settlement_evidence
from .decision_events import Scope,Lane,EventKind,ClockSource
from .decision_payload import _dump,_scope,encode,decode,event_identity
from .durable_decision_inbox import DurableDecisionClaim
from .holding_ownership import HoldingProof
from .native_quote_generation_fence import NativeQuoteGenerationFence
from .balance_custody_evidence import account_balance_current,account_source_digest
from .us_tp1_native_target import AppliedBuyFixture,_original_clear
from .us_tp1_policy_review import ReviewScope,ReviewContract,verify_review
from .us_standard_tp1_native_fixture import (USStandardTP1FixtureRoute,FixtureCurrent,tp1_identity,tp1_client,
    _hash,_fixture_value,_sha,_text,_check,AGE,ACTION)
from tp1_common_orderless_continuation import StageTargetRoot,StageAttemptTerminalAudit,NativeCancelSourceFixture,digest as common_digest,generic_cancel_row_is_source_proof
from tp1_common_locked_continuation import (PriorTerminalRoot,LinkedAttempt,read_locked_continuation,MODE,_primitive)
from us_tp1_native_cancel_fixture import FakeBook,verify_book,exact_original,exact_terminal_cancel,dg,dump
from trader.us.data_provider import normalize_us_order_status_row
from trader.us.utils.order_no import normalize_us_order_no

KIND="US_STANDARD_TP1_CONTINUATION_VALIDATION_V1"
MODE2="ISOLATED_ORDINAL2_FAKE_ONLY_NO_PRODUCT_AUTHORITY"
MODE2_PARTIAL="ISOLATED_ORDINAL2_FIRST_PARTIAL_CANCEL_FAKE_ONLY_NO_PRODUCT_AUTHORITY"

def client2(identity,target,prior_chain):
    _check(_sha(prior_chain),"terminal prefix")
    return tp1_client(identity,target)+":R2:"+prior_chain

@dataclass(frozen=True)
class USStandardTP1SecondProof:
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
    def valid(self):
        try:
            d=json.loads(self.body);qty=self.qty;leg=d["prior_leg"]
            return (type(self) is USStandardTP1SecondProof and self.identity==tp1_identity(self.scope,self.identity.lifecycle_id)
                and self.identity.action_instance is None and _text(self.attempt_id) and _sha(self.event_id) and _sha(self.event_digest)
                and type(qty) is int and qty>0 and _dump(d)==self.body and _hash(self.body)==self.digest
                and d["kind"]==KIND and d["scope"]==_scope(self.scope) and d["fixture_only"] is True
                and ("first_partial_fixture" not in d or (d["first_partial_fixture"] is True and qty==2))
                and d["order_authorized"] is False and d["ordinal"]==2 and _text(d["symbol"]) and d["symbol"]!="TQQQ"
                and d["action_key"]==self.identity.action_key and d["cycle"]==self.identity.lifecycle_id
                and d["attempt_id"]==self.attempt_id and d["client_key"]==self.client_key
                and d["event_id"]==self.event_id and d["event_digest"]==self.event_digest and d["qty"]==qty
                and all(_sha(d[x]) for x in ("target_digest","legacy_sha","candidate_sha","original_buy_enrollment",
                     "original_buy_receipt","original_buy_action","original_buy_cash_refresh_digest","original_target_row_digest","original_enrollment_row_digest","original_first_event_row_digest","root_source_digest","terminal_chain_digest","inventory_digest",
                     "current_context_digest","claim_token_digest","account_source_digest"))
                and self.client_key==client2(self.identity,d["target_digest"],d["terminal_chain_digest"])
                and d["target_qty"]==leg["requested_qty"] and type(d["target_qty"]) is int
                and type(d["confirmed_prior"]) is int and 0<d["confirmed_prior"]<d["target_qty"]
                and d["confirmed_prior"]==leg["filled_qty"] and qty==d["target_qty"]-d["confirmed_prior"]
                and leg["ordinal"]==1 and leg["state"]=="CANCELLED_PARTIAL_FILL" and leg["attempt_id"]!=self.attempt_id
                and leg["client_key"]!=self.client_key and leg["target_digest"]==d["target_digest"]
                and d["holding"]==d["initial_holding"]-d["confirmed_prior"] and 0<qty<=d["orderable"]<=d["holding"]
                and datetime.fromisoformat(leg["terminal_observed_at"])<datetime.fromisoformat(d["event_observed_at"])
                <=datetime.fromisoformat(d["decision_at"])<=self.deadline)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

@dataclass(frozen=True)
class USOrdinal2FixtureSource:
    """Explicit market fixture callbacks; common audit returns NO authority."""
    source_table:sa.Table
    read_root:object
    read_leg:object
    read_current:object
    verify_market_inventory:object

class USStandardTP1SecondFixture:
    def __init__(self,parent,*,source,mode):
        _check(type(parent) is USStandardTP1FixtureRoute and type(source) is USOrdinal2FixtureSource and mode in (MODE2,MODE2_PARTIAL)
            and type(source.source_table) is sa.Table and set(source.source_table.c.keys())=={"attempt","kind","body","digest"}
            and source.source_table.name=="cc_v4_fixture_us_tp1_cancel_raw_source"
            and all(callable(x) for x in (source.read_root,source.read_leg,source.read_current,source.verify_market_inventory)),
            "explicit ordinal2 fixture")
        self.parent=parent;self.source=source;self.runtime=parent.runtime;self.g=parent.g;self.partial_mode=mode==MODE2_PARTIAL
    def _one(self,c,t,key):return self.parent._one(c,t,key)
    def _root(self,c,identity,symbol):
        root,priors,root_source=self.source.read_root(c)
        _check(type(root) is StageTargetRoot and root.valid() and root.identity==identity and root.symbol==symbol
            and type(priors) is tuple and len(priors)==1 and type(priors[0]) is PriorTerminalRoot and priors[0].valid(root)
            and priors[0].side=="BUY" and priors[0].original_proof_digest==root.original_buy_enrollment
            and priors[0].terminal_receipt_digest==root.original_buy_receipt and priors[0].quantity==root.initial_holding
            and _sha(root_source),"exact original single terminal BUY/root")
        return root,priors[0],root_source
    def _first_leg(self,c,root):
        i=root.identity;g=self.g;a=self._one(c,g.actions,dict(action_key=i.action_key))
        attempts=c.execute(sa.select(g.attempts).where(g.attempts.c.action_key==i.action_key,
                           g.attempts.c.attempt_no==1).limit(2)).mappings().all()
        _check(a is not None and len(attempts)==1,"one first attempt")
        t=dict(attempts[0]);aid=t["attempt_id"];k=dict(attempt_id=aid)
        rows=[self._one(c,tab,k) for tab in (self.runtime._cash_gate.reserved,g.reservations,g.ack_bindings,
                                         g.dispatch_journal,self.runtime._buy.outcomes,self.runtime._sell.outcomes)]
        link=LinkedAttempt(dict(a),t,*(None if r is None else dict(r) for r in rows))
        leg=self.source.read_leg(c,root,link,None)
        _check(type(leg) is StageAttemptTerminalAudit and leg.valid(root) and leg.ordinal==1
            and leg.proof_kind==root.proof_kind and leg.state=="CANCELLED_PARTIAL_FILL" and leg.attempt_id==aid
            and 0<leg.filled_qty<leg.requested_qty==root.target_qty and leg.client_key==t["client_order_key"]
            and leg.filled_qty==t["cumulative_filled_qty"] and t["authoritative"] is True
            and link.cash_reservation is None and link.buy_outcome is None and link.sell_reservation is not None
            and link.ack is not None and link.journal is not None and link.sell_outcome is not None
            and self._one(c,g.us_standard_tp1_proofs,k)["proof_digest"]==leg.stage_proof_digest,
            "exact native ordinal1 cancelled prefix")
        return leg
    def _account(self,c,identity,inventory,*,ctx,now):
        g=self.g;phys=dict(market="US",account=identity.account_id,symbol=ctx.claim.item.event.symbol)
        source=inventory["account_source_proof"]
        poll=self._one(c,g.balance_poll_state,dict(market="US",account=identity.account_id))
        w=self._one(c,g.writer,dict(market="US",account=identity.account_id))
        observed=datetime.fromisoformat(source["observed"])
        digest=account_source_digest(ctx.claim.scope,ctx.term,source["source_token"],source["observed"],source["rows_sha256"])
        _check(w is not None and w["epoch"]==identity.trading_epoch_id and w["term"]==ctx.term
            and inventory["uncertain"] is False and inventory["snapshot_id"]==ctx.snapshot_id
            and source["source_digest"]==digest and poll is not None and poll["verified_token"]==source["source_token"]
            and poll["verified_source_digest"]==digest and poll["failures"]==0 and poll["next_ms"]==0 and poll["active_token"] is None
            and account_balance_current(inventory,ctx.claim.scope,identity,ctx.term,lambda:now),
            "exact current account source")
        return digest,observed
    def _current_signal(self,c,ctx,identity,root,leg,inventory,now):
        target,d,buy,binding=self.parent._read(c,ctx.claim.scope,root.symbol,identity.lifecycle_id)
        p=binding["candidate_payload"];base=binding["base_payload"];scope=ReviewScope(**p["scope"])
        review=ReviewContract(json.dumps(p,sort_keys=True,separators=(",",":"),ensure_ascii=False,allow_nan=False),binding["candidate_sha"])
        applied=AppliedBuyFixture(buy.verified_applied_qty,buy.verified_applied_notional,buy.receipt_digest,
            identity.account_id,root.symbol,identity.lifecycle_id,self.parent.basis,buy.price_basis)
        entry=applied.verified(scope);item=ctx.claim.item;h=[h for h in ctx.holdings.proven if h.symbol==root.symbol]
        qty=root.target_qty-leg.filled_qty
        _check(target.digest==root.target_digest and buy.enrollment_digest==root.original_buy_enrollment
            and binding["candidate_sha"]==root.candidate_sha and verify_review(review,base_contract=base,scope=scope) is not None
            and type(ctx.holdings) is HoldingProof and ctx.holdings.account_proven is True and ctx.holdings.scope==item.event.scope
            and not any(x[0] in (root.symbol,"*") for x in ctx.holdings.blocked)
            and len(h)==1 and h[0].owner=="US_STANDARD" and h[0].cycle_id==identity.lifecycle_id
            and (h[0].quantity,h[0].orderable)==(inventory["holding"],inventory["orderable"])
            and h[0].quantity==root.initial_holding-leg.filled_qty and 0<qty<=h[0].orderable<=h[0].quantity
            and entry is not None and self.parent._quote_current(ctx,now)
            and item.event.observed_at>leg.terminal_observed_at and 100*(item.quote.bid-entry)>=3*entry
            and _original_clear(item,ctx.holdings,ctx.position,ctx.evidence,ctx.risk,ctx.runner,now,AGE,entry,scope,
                       binding["candidate_portfolio_epoch_id"],base),"fresh original threshold/priority/residual ownership")
        # Frozen target remains; no new classification/prior daily query.
        return qty
    def _root_storage(self,c,root,buy):
        reg=self.parent.registry;i=root.identity
        key=dict(market="US",account=i.account_id,owner="US_STANDARD",cycle=i.lifecycle_id)
        target=self._one(c,reg.targets,dict(**key,stage="TP1"))
        enroll=self._one(c,reg.native_enrollment,key)
        refresh=self._one(c,self.runtime._cash_gate.cash_refreshes,dict(attempt_id=buy.attempt_id))
        _check(target is not None and target["body"]==root.target_body and target["digest"]==root.target_digest
            and target["symbol"]==root.symbol and target["contract_sha"]==root.candidate_sha
            and _hash(target["body"])==target["digest"] and enroll is not None
            and enroll["attempt_id"]==buy.attempt_id and enroll["contract_sha"]==root.candidate_sha
            and enroll["digest"]==root.original_buy_enrollment and _hash(enroll["body"])==enroll["digest"]
            and refresh is not None and refresh["market"]=="US" and refresh["account"]==i.account_id
            and refresh["snapshot_id"]!=refresh["previous_snapshot_id"] and _text(refresh["proof_digest"]),
            "exact original native root and BUY cash refresh")
        ev=self._one(c,self.runtime._inbox.events,dict(identity=root.first_event_id))
        _check(ev is not None and ev["state"]=="NO_ORDER" and ev["no_order_reason"]=="US_NATIVE_PROTECTION_HOLD"
            and ev["token"] is None and ev["term"] is None and ev["symbol"]==root.symbol and ev["digest"]==root.first_event_digest,"exact original first target event")
        item=decode(ev["payload"],ev["digest"])
        _check(event_identity(item)==root.first_event_id and encode(item)[1]==root.first_event_digest
            and item.event.scope==self.runtime._scope and item.event.symbol==root.symbol
            and item.event.observed_at==root.first_event_observed_at and item.event.clock_source is ClockSource.NATIVE_EXCHANGE
            and item.lane is Lane.PB1_PROTECTION
            and self._one(c,self.runtime._sell.outcomes,dict(identity=root.first_event_id)) is None
            and self._one(c,self.runtime._buy.outcomes,dict(identity=root.first_event_id)) is None,
            "actual original first target HOLD event")
        return tuple(common_digest(_primitive(dict(x))) for x in (target,enroll,refresh,ev))

    def _build(self,c,ctx,identity,inventory,attempt):
        root,buy,src=self._root(c,identity,ctx.claim.item.event.symbol);leg=self._first_leg(c,root)
        g=self.g;now=self.runtime._gate.clock();qty=self._current_signal(c,ctx,identity,root,leg,inventory,now)
        audit=read_locked_continuation(c,runtime=self.runtime,identity=identity,symbol=root.symbol,writer_term=ctx.term,
            snapshot_id=ctx.snapshot_id,market_proof_table=g.us_standard_tp1_proofs,
            market_source_tables=(self.source.source_table,),market_root_tables=(self.parent.registry.native_enrollment,self.parent.registry.targets),read_root=self.source.read_root,read_leg=self.source.read_leg,
            read_current=self.source.read_current,verify_market_inventory=self.source.verify_market_inventory,mode=MODE)
        result=audit.continuation
        _check(audit.status=="REMAINDER_AUDIT_ONLY" and result is not None and result.order_authorized is False
            and result.stage_completed is False and result.terminal_chain_digest==leg.terminal_chain_digest(root)
            and result.confirmed_stage_fill==leg.filled_qty and result.remaining_target==result.diagnostic_qty==root.target_qty-leg.filled_qty
            and _sha(audit.inventory_digest) and not c.execute(sa.select(g.us_standard_tp1_second_proofs.c.attempt_id).limit(1)).first(),
            "same-writer common terminal audit (not authority)")
        _check(dict(self._one(c,g.custody,dict(market="US",account=identity.account_id,symbol=root.symbol)))==dict(inventory),"final exact custody after common audit")
        now=self.runtime._gate.clock();source_digest,observed=self._account(c,identity,inventory,ctx=ctx,now=now)
        _check(observed>leg.terminal_observed_at and inventory["revision"]>leg.terminal_custody_revision
            and _text(attempt) and attempt not in (leg.attempt_id,buy.attempt_id),"distinct current generation/attempt")
        target_row_digest,enrollment_row_digest,refresh_digest,first_event_row_digest=self._root_storage(c,root,buy)
        ev=ctx.claim.item.event;ed=encode(ctx.claim.item)[1];chain=leg.terminal_chain_digest(root)
        client=client2(identity,root.target_digest,chain)
        _check(client not in (leg.client_key,buy.client_key),"distinct client")
        data=dict(kind=KIND,scope=_scope(ctx.claim.scope),symbol=root.symbol,cycle=identity.lifecycle_id,
          action_key=identity.action_key,attempt_id=attempt,client_key=client,ordinal=2,qty=qty,target_qty=root.target_qty,
          confirmed_prior=leg.filled_qty,initial_holding=root.initial_holding,holding=inventory["holding"],orderable=inventory["orderable"],
          snapshot_id=ctx.snapshot_id,custody_revision=inventory["revision"],term=ctx.term,account_source_digest=source_digest,
          account_source_observed_at=observed.isoformat(),target_digest=root.target_digest,legacy_sha=root.legacy_sha,
          candidate_sha=root.candidate_sha,original_buy_enrollment=root.original_buy_enrollment,
          original_buy_receipt=root.original_buy_receipt,original_buy_action=buy.identity.action_key,
          original_buy_cash_refresh_digest=refresh_digest,original_target_row_digest=target_row_digest,
          original_enrollment_row_digest=enrollment_row_digest,original_first_event_row_digest=first_event_row_digest,root_source_digest=src,terminal_chain_digest=chain,prior_leg=leg.payload(),inventory_digest=audit.inventory_digest,
          current_context_digest=_hash(_dump(_fixture_value(ctx))),claim_token_digest=_hash(ctx.claim.token),
          event_id=ctx.claim.identity,event_digest=ed,event_observed_at=ev.observed_at.isoformat(),
          source_generation=ev.generation,source_sequence=ev.sequence,current_bid=str(ctx.claim.item.quote.bid),
          current_ask=str(ctx.claim.item.quote.ask),decision_at=ctx.now.isoformat(),
          deadline=(min(ev.source_at,ev.observed_at)+AGE).isoformat(),fixture_only=True,order_authorized=False)
        if self.partial_mode:
            _check(qty==2,"selected exact first partial fixture target2")
            data["first_partial_fixture"]=True
        if self.parent._historical_capture is not None:data["historical_source"]=self.parent._capture_historical_context(c,ctx,data)
        body=_dump(data)
        proof=USStandardTP1SecondProof(ctx.claim.scope,identity,ctx.claim.identity,ed,attempt,client,qty,body,_hash(body))
        _check(proof.valid(),"exact ordinal2 canonical proof")
        return proof
    def prepare(self,claim,*,holdings,position,evidence,risk_witness,runner_evidence,prior,attempt_id,
                 writer_term,custody_snapshot_id,verified_fresh_custody):
        _check(type(claim) is DurableDecisionClaim and claim.lane is Lane.PB1_PROTECTION and claim.scope==self.runtime._scope
            and event_identity(claim.item)==claim.identity and claim.term==writer_term==self.runtime._writer_term
            and verified_fresh_custody is True,"exact current claim")
        ctx=FixtureCurrent(claim,deepcopy(holdings),deepcopy(position),deepcopy(evidence),deepcopy(risk_witness),
                            deepcopy(runner_evidence),deepcopy(prior),self.runtime._gate.clock(),custody_snapshot_id,writer_term)
        sym=claim.item.event.symbol;h=[p for p in holdings.proven if p.symbol==sym]
        _check(len(h)==1,"owned holding");identity=tp1_identity(claim.scope,h[0].cycle_id)
        with self.g.engine.begin() as c:
            key=dict(market="US",account=identity.account_id);phys=dict(**key,symbol=sym)
            w=self.g._locked(c,self.g.writer,key,"term");inv=self.g._locked(c,self.g.custody,phys,"holding")
            _check(w is not None and inv is not None,"same writer/custody")
            proof=self._build(c,ctx,identity,inv,attempt_id)
        self.parent._contexts[proof.event_id]=ctx
        return proof
    def verify_reservation(self,c,proof,inventory):
        try:
            ctx=self.parent._contexts.get(proof.event_id)
            if ctx is None or not proof.valid():return False
            expected=self._build(c,ctx,proof.identity,inventory,proof.attempt_id)
            ev=self._one(c,self.runtime._inbox.events,dict(identity=proof.event_id))
            return expected==proof and ev is not None and (ev["payload"],ev["digest"])==encode(ctx.claim.item) and ev["state"]=="CLAIMED" and ev["token"]==ctx.claim.token and ev["term"]==ctx.term
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return False
    def stored(self,c,identity,attempt):
        row=self._one(c,self.g.us_standard_tp1_second_proofs,dict(attempt_id=attempt))
        if row is None:return None
        d=json.loads(row["payload"]);scope=self.runtime._scope
        proof=USStandardTP1SecondProof(scope,identity,d["event_id"],d["event_digest"],attempt,d["client_key"],d["qty"],row["payload"],row["proof_digest"])
        if (not proof.valid() or d.get("first_partial_fixture",False) is not self.partial_mode or row["market"]!="US" or row["account"]!=identity.account_id or row["cycle"]!=identity.lifecycle_id
            or row["stage"]!="TP1" or row["ordinal"]!=2 or row["prior_chain_digest"]!=d["terminal_chain_digest"]):return None
        return proof
    def _prefix(self,c,proof):
        d=json.loads(proof.body);root,buy,src=self._root(c,proof.identity,proof.symbol);leg=self._first_leg(c,root)
        _check((root.target_digest,root.legacy_sha,root.candidate_sha,root.original_buy_enrollment,root.original_buy_receipt,
                 buy.identity.action_key,src,leg.terminal_chain_digest(root),leg.payload())==
             (d["target_digest"],d["legacy_sha"],d["candidate_sha"],d["original_buy_enrollment"],d["original_buy_receipt"],
              d["original_buy_action"],d["root_source_digest"],d["terminal_chain_digest"],d["prior_leg"]),"exact retained ordinal1 prefix")
        # After all market root/leg callbacks, exact original target and
        # enrollment full canonical row digests plus terminal BUY refresh
        # must still be identical to the locked common reservation witness.
        _check(self._root_storage(c,root,buy)==(d["original_target_row_digest"],d["original_enrollment_row_digest"],
            d["original_buy_cash_refresh_digest"],d["original_first_event_row_digest"]),"exact immutable root/refresh/event after callbacks")
        # Native raw source rows must still be exactly the same independently
        # retained source after the market callback. No opaque prefix hash.
        tab=self.source.source_table;pr=self._one(c,tab,dict(attempt=leg.attempt_id,kind="PARTIAL_BOOK"))
        cr=self._one(c,tab,dict(attempt=leg.attempt_id,kind="CANCEL_SOURCE"))
        _check(pr is not None and cr is not None and _hash(pr["body"])==pr["digest"]
            and cr["body"]==dump(leg.cancel.payload()) and cr["digest"]==leg.cancel.sha256,"retained exact raw first source")
        raw=json.loads(pr["body"]);rows=[r for p in raw["pages"] for r in p["response"]["output"]]
        book=FakeBook(proof.scope,datetime.fromisoformat(raw["observed_at"]),pr["body"],pr["digest"],raw["query"]["query_id"],
               len(raw["pages"]),tuple(normalize_us_order_status_row(r) for r in rows))
        pp=exact_original(book,symbol=root.symbol,broker_order_no=leg.broker_order_no,requested=leg.requested_qty,
                filled=leg.filled_qty,open_qty=leg.cancel.cancelled,price=leg.cumulative_notional/leg.filled_qty,
                submitted_at=leg.submitted_at,status="PARTIALLY_FILLED")
        _check(pp is not None and dg(dict(kind="US_ORIGINAL_NATIVE_ACK_FAKE_BOOK_FIXTURE_V1",attempt_id=leg.attempt_id,
            client_key=leg.client_key,action_key=root.identity.action_key,broker_order_no=leg.broker_order_no,symbol=root.symbol,
            side="SELL",exchange=leg.exchange,book_digest=book.raw_pages_digest,raw=pp["raw"],source_authenticated=False))==leg.ack_digest,
            "exact original partial source ACK")
        terminal_raw=json.loads(leg.cancel.raw_pages_json)
        rows=[r for p in terminal_raw["pages"] for r in p["response"]["output"]]
        terminal=FakeBook(proof.scope,leg.terminal_observed_at,leg.cancel.raw_pages_json,leg.cancel.raw_pages_digest,
              leg.cancel.query_id,leg.cancel.pages,tuple(normalize_us_order_status_row(r) for r in rows))
        _check(exact_terminal_cancel(terminal,symbol=root.symbol,broker_order_no=leg.broker_order_no,
              cancel_order_no=leg.cancel.cancel_order_no,requested=leg.requested_qty,filled=leg.filled_qty,
              cancelled=leg.cancel.cancelled,price=leg.cumulative_notional/leg.filled_qty,submitted_at=leg.submitted_at) is not None,
              "exact retained first terminal source")
        return root,buy,leg

    def _active_inventory(self,c,proof,*,phase,receipt=None,observation=None,cancel_proof=None,cancel_custody=None,third_extension=None):
        """Exact selected fixture inventory; the common terminal audit is never
        called on an active action. Only the own ordinal2 envelope is added.
        All native source/market-specific economics re-read under caller lock.
        """
        d=json.loads(proof.body);i=proof.identity;g=self.g;rt=self.runtime
        partial_mode=d.get("first_partial_fixture",False)
        _check(partial_mode is self.partial_mode and (phase not in ("CANCEL","TERMINAL") or partial_mode is True),"exact durable partial fixture mode")
        cancelled=phase=="TERMINAL";after_partial=phase in ("CANCEL","TERMINAL")
        root,buy,leg=self._prefix(c,proof)
        if third_extension is not None:
            from .us_standard_tp1_third_fixture import USStandardTP1ThirdActiveProjection,USStandardTP1ThirdFixture
            authority=self.parent.third
            _check(type(authority) is USStandardTP1ThirdFixture and authority.second is self
                and authority._extension_context.get()==(c,third_extension) and phase=="TERMINAL" and type(third_extension) is USStandardTP1ThirdActiveProjection
                and third_extension.second_proof==proof and third_extension.proof.identity==i
                and third_extension.proof.target_digest==root.target_digest,"exact private third extension")
        stored=self.stored(c,i,proof.attempt_id)
        _check(stored==proof,"exact durable second proof")
        pri=leg.attempt_id;aid=proof.attempt_id;ids=(buy.attempt_id,pri,aid)
        clients=(buy.client_key,leg.client_key,proof.client_key)
        phys=dict(market="US",account=i.account_id,symbol=proof.symbol)
        b=g.binding
        owners=c.execute(sa.select(b.c.owner,b.c.lifecycle).where(g._where(b,dict(**phys,epoch=i.trading_epoch_id))).limit(2)).all()
        _check(owners==[("US_STANDARD",i.lifecycle_id)],"current exact ownership")
        def closed(table,columns,expected):
            if third_extension is not None:expected+=third_extension.exact_rows(table,columns)
            rows=c.execute(sa.select(*(table.c[x] for x in columns)).limit(len(expected)+1)).all()
            _check(len(rows)==len(expected) and set(tuple(r) for r in rows)==set(expected),"closed selected fixture "+table.name)
        # Selected validation database contains only this cycle's economics
        # (other holdings do not have order rows). Global closure is not a
        # production history policy. Reject orphan rows, not hide own active.
        a=g.actions;t=g.attempts;r=g.reservations;br=rt._cash_gate.reserved;k=g.ack_bindings;j=g.dispatch_journal
        closed(a,("action_key",),((buy.identity.action_key,),(i.action_key,)))
        closed(t,("attempt_id","action_key","client_order_key","attempt_no"),
            ((buy.attempt_id,buy.identity.action_key,buy.client_key,1),(pri,i.action_key,leg.client_key,1),(aid,i.action_key,proof.client_key,2)))
        closed(r,("attempt_id","client_key","requested","terminal"),((pri,leg.client_key,root.target_qty,True),(aid,proof.client_key,proof.qty,cancelled)))
        closed(br,("attempt_id","client_key","terminal","filled_qty"),((buy.attempt_id,buy.client_key,True,buy.quantity),))
        closed(rt._buy.outcomes,("attempt_id","action_key","client_key","qty"),((buy.attempt_id,buy.identity.action_key,buy.client_key,buy.quantity),))
        closed(rt._sell.outcomes,("attempt_id","action_key","client_key","qty"),((pri,i.action_key,leg.client_key,root.target_qty),(aid,i.action_key,proof.client_key,proof.qty)))
        closed(g.us_standard_tp1_proofs,("attempt_id","proof_digest"),((pri,leg.stage_proof_digest),))
        closed(g.us_standard_tp1_second_proofs,("attempt_id","proof_digest"),((aid,proof.digest),))
        if getattr(g,"us_standard_tp1_third_proofs",None) is not None:
            closed(g.us_standard_tp1_third_proofs,("attempt_id","proof_digest"),())
        closed(self.parent.registry.native_enrollment,("attempt_id","digest"),((buy.attempt_id,root.original_buy_enrollment),))
        closed(self.parent.registry.targets,("digest","symbol"),((root.target_digest,root.symbol),))
        closed(rt._cash_gate.cash_refreshes,("attempt_id",),((buy.attempt_id,),))
        cancel_rows=((pri,leg.cancel.cancel_order_no,leg.terminal_native_witness_digest),)
        if cancelled:
            _check(cancel_proof is not None,"own exact terminal source")
            cancel_rows+=((aid,cancel_proof.cancel_order_no,cancel_proof.proof_digest),)
        closed(g.cancel_proofs,("attempt_id","cancel_order_no","proof_digest"),cancel_rows)
        for tab in (g.local_no_send,g.tqqq_cancel_proofs,g.tqqq_exit_proofs,g.us_runner_proofs,g.us_runner_quote_refresh):
            closed(tab,("attempt_id",),())
        act=self._one(c,a,dict(action_key=i.action_key));trow=self._one(c,t,dict(attempt_id=aid));res=self._one(c,r,dict(attempt_id=aid))
        event=self._one(c,rt._inbox.events,dict(identity=proof.event_id));out=self._one(c,rt._sell.outcomes,dict(identity=proof.event_id))
        _check(all(x is not None for x in (act,trow,res,event,out))
            and act["target_qty"]==root.target_qty
            and act["filled_qty_before_attempt"]==(2 if third_extension is not None else leg.filled_qty)
            and act["active_attempt_id"]==(third_extension.action["active_attempt_id"] if third_extension is not None else (None if cancelled else aid))
            and (third_extension is None or dict(act)==third_extension.action)
            and all(act[f]==getattr(i,f) for f in ("env","market","account_id","trading_epoch_id","strategy_owner","lifecycle_id","trade_date"))
            and act["action_instance"] is None and act["action"]==ACTION and act["trade_date"]==i.trade_date
            and all(res[x]==v for x,v in phys.items()) and res["writer_term"]==d["term"] and res["action_key"]==i.action_key
            and res["filled"]==(1 if after_partial else 0) and res["terminal"] is cancelled and res["client_key"]==proof.client_key
            and trow["requested_qty"]==proof.qty and trow["attempt_no"]==2 and trow["client_order_key"]==proof.client_key
            and event["state"]=="DONE" and event["digest"]==proof.event_digest and event["symbol"]==proof.symbol
            and out["digest"]==event["digest"] and out["attempt_id"]==aid and out["action_key"]==i.action_key and out["client_key"]==proof.client_key
            and out["qty"]==proof.qty and out["native_quote_deadline"]==proof.deadline.isoformat()
            and out["native_quote_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(proof.event_id,proof.event_digest,
                         i.action_key,aid,proof.deadline.isoformat()),"exact own ordinal2 linked native action")
        item=decode(event["payload"],event["digest"])
        _check(encode(item)[1]==proof.event_digest and item.event.scope==proof.scope and item.event.symbol==proof.symbol
            and item.event.kind is EventKind.QUOTE and item.lane is Lane.PB1_PROTECTION and item.event.clock_source is ClockSource.NATIVE_EXCHANGE
            and item.event.generation==d["source_generation"] and item.event.sequence==d["source_sequence"]
            and item.event.observed_at.isoformat()==d["event_observed_at"] and item.event.observed_at>leg.terminal_observed_at
            and str(item.quote.bid)==d["current_bid"] and str(item.quote.ask)==d["current_ask"],"linked original ordinal2 native quote")
        # Original ACK and journal identity of prior root plus exact first
        # terminal are independently verified by source callbacks.
        ack=self._one(c,k,dict(attempt_id=aid));journal=self._one(c,j,dict(attempt_id=aid))
        prior_ack=self._one(c,k,dict(attempt_id=buy.attempt_id));_check(prior_ack is not None,"original BUY ACK")
        ack_expected=((buy.attempt_id,buy.client_key,prior_ack["broker_order_no"]), (pri,leg.client_key,leg.broker_order_no))
        journal_expected=((buy.attempt_id,buy.identity.action_key),(pri,i.action_key))
        if journal is not None:
            _check(journal["action_key"]==i.action_key and journal["writer_term"]==d["term"] and journal["snapshot_id"]==d["snapshot_id"]
                and _sha(journal["token_digest"]) and journal["kr_native_intent"] is None,"own journal")
            journal_expected+=((aid,i.action_key),)
        closed(j,("attempt_id","action_key"),journal_expected)
        original_receipts=c.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id==buy.attempt_id).limit(33)).mappings().all()
        _check(1<=len(original_receipts)<=32 and sum(x["digest"]==buy.terminal_receipt_digest for x in original_receipts)==1,
               "BUY receipt inventory")
        original_keys=tuple((buy.attempt_id,x["digest"],"APPLIED") for x in original_receipts)+((pri,leg.receipt_digest,"APPLIED"),)
        econ=applications;evd=settlement_evidence
        prior_apps=((buy.client_key,"BUY",buy.quantity,buy.notional),(leg.client_key,"SELL",leg.filled_qty,leg.cumulative_notional))
        from .original_ack_identity import receipt_ack_matches
        from .settlement_inbox import _digest as original_receipt_digest
        def original_observation(rr,identity,attempt,client,side,requested,ack):
            _check(rr is not None and rr["attempt_id"]==attempt and rr["state"]=="APPLIED"
                and all(rr[z]==v for z,v in phys.items()) and rr["native_kr_book_proof"] is None,
                "exact prior receipt physical/state")
            body=rr["body"];raw=body["observation"];idbody=asdict(identity);idbody["trade_date"]=identity.trade_date.isoformat()
            _check(original_receipt_digest(body)==rr["digest"] and body["identity"]==idbody and body["symbol"]==proof.symbol
                and body["attempt_id"]==attempt,"exact original prior receipt identity")
            data=dict(raw);data["broker_trade_date"]=date.fromisoformat(data["broker_trade_date"])
            data["execution_price"]=Decimal(data["execution_price"])
            obs0=SettlementObservation(**data)
            _check(obs0.env==identity.env and obs0.market=="US" and obs0.account_scope==i.account_id
                and obs0.trading_epoch_id==identity.trading_epoch_id and obs0.strategy_owner=="US_STANDARD"
                and obs0.position_cycle_id==identity.lifecycle_id and obs0.client_order_key==client
                and obs0.broker_trade_date==identity.trade_date and obs0.exchange=="NASD" and obs0.side==side and obs0.currency=="USD"
                and obs0.requested_qty==requested and type(obs0.cumulative_qty) is int and 0<obs0.cumulative_qty<=requested
                and obs0.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL" and obs0.execution_qty is None
                and type(obs0.execution_price) is Decimal and obs0.execution_price.is_finite() and obs0.execution_price>0
                and receipt_ack_matches(ack,obs0) and ack["side"]==side and ack["symbol"]==proof.symbol,
                "exact original prior observation/native ACK")
            key=canonical_settlement_key(obs0);eid=_evidence_id(obs0);e=self._one(c,evd,dict(evidence_id=eid))
            fields=("env","market","account_scope","trading_epoch_id","strategy_owner","position_cycle_id",
                "client_order_key","broker_trade_date","exchange","side","currency")
            _check(e is not None and e["settlement_key"]==key and all(e[n]==getattr(obs0,n) for n in fields)
                and e["broker_order_no"]==obs0.broker_order_no and e["evidence_type"]==obs0.evidence_type
                and e["evidence_digest"]==obs0.evidence_digest and e["confirmed_cumulative_qty"]==obs0.cumulative_qty
                and e["execution_price"]==obs0.execution_price and e["execution_qty"] is None,
                "exact prior native evidence economics")
            return obs0,key,eid
        def verify_application(last,key,eid,expected_qty,expected_notional,settled):
            ap=self._one(c,econ,dict(settlement_key=key));fields=("env","market","account_scope","trading_epoch_id","strategy_owner",
                "position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency","requested_qty")
            _check(ap is not None and all(ap[n]==getattr(last,n) for n in fields) and ap["applied_qty"]==ap["priced_qty"]==expected_qty
                and ap["applied_notional"]==expected_notional==last.cumulative_qty*last.execution_price
                and ap["price_status"]=="CONFIRMED" and ap["settlement_status"]==settled and ap["last_evidence_id"]==eid,
                "exact prior economic application")
        by_buy=[]
        for rr in original_receipts:
            ob,key,eid=original_observation(rr,buy.identity,buy.attempt_id,buy.client_key,"BUY",buy.quantity,prior_ack)
            by_buy.append((ob,key,eid,rr["digest"]))
        by_buy.sort(key=lambda row:row[0].cumulative_qty)
        _check(len({x[0].cumulative_qty for x in by_buy})==len(by_buy)
            and len({x[1] for x in by_buy})==1 and all(x[0].cumulative_qty*x[0].execution_price<=y[0].cumulative_qty*y[0].execution_price
                  for x,y in zip(by_buy,by_buy[1:])),"complete monotonic original BUY receipt/evidence history")
        last,key,eid,dig=by_buy[-1]
        _check(last.cumulative_qty==buy.quantity and dig==buy.terminal_receipt_digest,"exact terminal original BUY")
        verify_application(last,key,eid,buy.quantity,buy.notional,"SETTLED")
        first_rr=self._one(c,g.receipts,dict(digest=leg.receipt_digest))
        first_ack=self._one(c,k,dict(attempt_id=pri))
        first_obs,key,eid=original_observation(first_rr,i,pri,leg.client_key,"SELL",leg.requested_qty,first_ack)
        _check(first_obs.cumulative_qty==leg.filled_qty and first_obs.broker_order_no==leg.broker_order_no,
               "exact first terminal partial receipt")
        verify_application(first_obs,key,eid,leg.filled_qty,leg.cumulative_notional,"PARTIALLY_SETTLED")
        original_evidence=tuple((x[0].client_order_key,x[0].side,x[0].cumulative_qty,x[0].execution_price,x[0].evidence_digest)
                    for x in by_buy)+((first_obs.client_order_key,first_obs.side,first_obs.cumulative_qty,first_obs.execution_price,first_obs.evidence_digest),)
        source=self.source.source_table
        first_raw=((pri,"PARTIAL_BOOK"),(pri,"CANCEL_SOURCE"))
        if phase=="PREIO":
            _check(ack is None and trow["authoritative"] is False and trow["cumulative_filled_qty"] is None
                and act["cumulative_filled_qty"] is None and act["remaining_target_qty"] is None
                and ((journal is None and trow["attempt_state"]=="CREATED" and act["action_state"]=="IN_FLIGHT")
                    or (journal is not None and journal["status"]=="POSSIBLE_SEND" and trow["attempt_state"]=="UNRESOLVED" and act["action_state"]=="UNCERTAIN")),
                "own unarmed or possible-send state")
            closed(k,("attempt_id","client_key","broker_order_no"),ack_expected)
            closed(g.receipts,("attempt_id","digest","state"),original_keys)
            closed(econ,("client_order_key","side","applied_qty","applied_notional"),prior_apps)
            closed(evd,("client_order_key","side","confirmed_cumulative_qty","execution_price","evidence_digest"),tuple(original_evidence))
            closed(source,("attempt","kind"),first_raw)
        elif phase=="RECEIPT":
            obs=observation
            expected_fill=1 if partial_mode else proof.qty
            _check(not partial_mode or proof.qty==2,"exact first partial quantity mode")
            custody=self._one(c,g.custody,phys)
            _check(custody is not None and custody["holding"]==d["holding"]==root.initial_holding-leg.filled_qty
                and custody["revision"]==d["custody_revision"] and custody["snapshot_id"]==d["snapshot_id"],
                "exact local pre-delta residual custody, no live freshness")
            _check(type(obs) is SettlementObservation and receipt is not None and receipt["attempt_id"]==aid and receipt["state"]=="PENDING"
                and obs.requested_qty==proof.qty and obs.cumulative_qty==expected_fill and obs.client_order_key==proof.client_key
                and obs.side=="SELL" and obs.currency=="USD" and obs.evidence_type=="KIS_ORDER_CUMULATIVE_ACTUAL"
                and ack is not None and ack["side"]=="SELL" and ack["client_key"]==proof.client_key and ack["broker_order_no"]==obs.broker_order_no
                and ack["trade_date"]==obs.broker_trade_date==i.trade_date and ack["exchange"]==obs.exchange=="NASD"
                and all(ack[x]==v for x,v in phys.items()) and journal is not None and journal["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
                and trow["attempt_state"]=="ACKED" and trow["authoritative"] is True and trow["cumulative_filled_qty"]==0
                and act["action_state"]=="IN_FLIGHT" and act["cumulative_filled_qty"]==leg.filled_qty
                and act["remaining_target_qty"]==proof.qty,
                "exact own full native receipt before economic application")
            from .original_ack_identity import receipt_ack_matches,receipt_order_identity
            _check(receipt_ack_matches(ack,obs) and receipt_order_identity("US","US_STANDARD",obs.broker_order_no) not in
                 {receipt_order_identity("US","US_STANDARD",x) for x in (prior_ack["broker_order_no"],leg.broker_order_no,leg.cancel.cancel_order_no)},
                "distinct native order identity")
            closed(k,("attempt_id","client_key","broker_order_no"),ack_expected+((aid,proof.client_key,obs.broker_order_no),))
            closed(g.receipts,("attempt_id","digest","state"),original_keys+((aid,receipt["digest"],"PENDING"),))
            # settle_atomic inserted this new app zero watermark and native
            # evidence inside the same transaction before the callback.
            ap=self._one(c,econ,dict(settlement_key=canonical_settlement_key(obs)))
            ee=self._one(c,evd,dict(evidence_id=_evidence_id(obs)))
            _check(ap is not None and ee is not None and (ap["applied_qty"],ap["applied_notional"],ap["priced_qty"])==(0,Decimal(0),0)
                and ap["last_evidence_id"] is None and ap["requested_qty"]==proof.qty
                and ap["price_status"]=="PRICE_PENDING" and ap["settlement_status"]=="QUANTITY_PENDING"
                and ee["settlement_key"]==ap["settlement_key"] and ee["evidence_digest"]==obs.evidence_digest
                and ee["confirmed_cumulative_qty"]==expected_fill and ee["execution_price"]==obs.execution_price
                and ee["broker_order_no"]==obs.broker_order_no and ee["evidence_type"]==obs.evidence_type and ee["execution_qty"] is None
                and all(ap[f]==ee[f]==getattr(obs,f) for f in ("env","market","account_scope","trading_epoch_id","strategy_owner",
                    "position_cycle_id","client_order_key","broker_trade_date","exchange","side","currency")),
                "exact transaction-provisional receipt economics")
            closed(econ,("client_order_key","side","applied_qty","applied_notional"),prior_apps+((proof.client_key,"SELL",0,Decimal(0)),))
            closed(evd,("client_order_key","side","confirmed_cumulative_qty","execution_price","evidence_digest"),
                   tuple(original_evidence)+((proof.client_key,"SELL",expected_fill,obs.execution_price,obs.evidence_digest),))
            closed(source,("attempt","kind"),first_raw+((aid,"SECOND_BOOK"),))
            raw=self._one(c,source,dict(attempt=aid,kind="SECOND_BOOK"))
            _check(raw is not None and _hash(raw["body"])==raw["digest"],"retained second complete fake raw source")
            bookdata=json.loads(raw["body"]);rows=[row for page in bookdata["pages"] for row in page["response"]["output"]]
            book=FakeBook(proof.scope,datetime.fromisoformat(bookdata["observed_at"]),raw["body"],raw["digest"],
                         bookdata["query"]["query_id"],len(bookdata["pages"]),tuple(normalize_us_order_status_row(row) for row in rows))
            parsed=verify_book(book)
            _check(parsed is not None and exact_terminal_cancel(book,symbol=proof.symbol,broker_order_no=leg.broker_order_no,
                cancel_order_no=leg.cancel.cancel_order_no,requested=leg.requested_qty,filled=leg.filled_qty,
                cancelled=leg.cancel.cancelled,price=leg.cumulative_notional/leg.filled_qty,submitted_at=leg.submitted_at) is not None,
                "second source retains exact prior cancel")
            candidates=[x for x in parsed if x["canonical_order_no"]==normalize_us_order_no(obs.broker_order_no)]
            _check(len(candidates)==1,"one exact second source row")
            at=datetime.fromisoformat(candidates[0]["submitted_at_utc"])
            row=exact_original(book,symbol=proof.symbol,broker_order_no=obs.broker_order_no,requested=proof.qty,
                  filled=expected_fill,open_qty=proof.qty-expected_fill,price=obs.execution_price,submitted_at=at,status="PARTIALLY_FILLED" if partial_mode else "FILLED")
            if partial_mode:self._closed_book(c,book,root,buy,leg,obs.broker_order_no)
            _check(row is not None and item.event.observed_at<=at<book.observed_at and at>leg.terminal_observed_at
                and dg(dict(kind="US_ORIGINAL_NATIVE_SECOND_CANDIDATE_FAKE_BOOK_V1",attempt_id=aid,
                    client_key=proof.client_key,book=book.raw_pages_digest,raw=row["raw"]))==ack["proof_digest"]==obs.evidence_digest,
                "exact retained own native source, no live quote required")
        elif phase in ("CANCEL","TERMINAL"):
            # Exact first-positive partial only. No later own cumulative
            # increment, uncertain receipt or third order is admitted.
            _check(proof.qty==2 and cancel_proof is not None and cancel_proof.valid()
                and cancel_proof.custody_witness is not None and cancel_proof.requested==2 and cancel_proof.filled==1
                and cancel_proof.cancelled==1 and cancel_proof.open_qty==0 and cancel_proof.client_key==proof.client_key
                and cancel_proof.trade_date==i.trade_date and cancel_proof.exchange=="NASD"
                and ack is not None and journal is not None and journal["status"] in ("POSSIBLE_SEND","FAKE_ACK_LOST","FAKE_ACK_OBSERVED")
                and ack["side"]=="SELL" and ack["client_key"]==proof.client_key
                and ack["broker_order_no"]==cancel_proof.broker_order_no and ack["trade_date"]==i.trade_date
                and ack["exchange"]=="NASD" and all(ack[x]==v for x,v in phys.items())
                and trow["attempt_state"]==("CANCELLED_PARTIAL_FILL" if cancelled else "PARTIALLY_FILLED")
                and trow["authoritative"] is True and trow["cumulative_filled_qty"]==1
                and (third_extension is not None and dict(act)==third_extension.action or third_extension is None
                    and act["action_state"]=="PARTIALLY_SATISFIED" and act["cumulative_filled_qty"]==leg.filled_qty+1
                    and act["remaining_target_qty"]==proof.qty-1),"exact locally applied second partial")
            rows=c.execute(sa.select(g.receipts).where(g.receipts.c.attempt_id==aid).limit(2)).mappings().all()
            _check(len(rows)==1 and rows[0]["state"]=="APPLIED","exact own APPLIED partial")
            rr=rows[0]
            obs,key,eid=original_observation(rr,i,aid,proof.client_key,"SELL",proof.qty,ack)
            _check(obs.cumulative_qty==1 and obs.broker_order_no==cancel_proof.broker_order_no
                and obs.evidence_digest==ack["proof_digest"],"exact locally applied second native receipt")
            verify_application(obs,key,eid,1,obs.execution_price,"PARTIALLY_SETTLED")
            closed(k,("attempt_id","client_key","broker_order_no"),ack_expected+((aid,proof.client_key,obs.broker_order_no),))
            closed(g.receipts,("attempt_id","digest","state"),original_keys+((aid,rr["digest"],"APPLIED"),))
            closed(econ,("client_order_key","side","applied_qty","applied_notional"),prior_apps+((proof.client_key,"SELL",1,obs.execution_price),))
            closed(evd,("client_order_key","side","confirmed_cumulative_qty","execution_price","evidence_digest"),
                tuple(original_evidence)+((proof.client_key,"SELL",1,obs.execution_price,obs.evidence_digest),))
            closed(source,("attempt","kind"),first_raw+((aid,"SECOND_BOOK"),(aid,"SECOND_CANCEL_SOURCE")))
            raw=self._one(c,source,dict(attempt=aid,kind="SECOND_BOOK"))
            book=self._book(proof.scope,raw)
            self._closed_book(c,book,root,buy,leg,obs.broker_order_no)
            row=next(x for x in verify_book(book) if x["canonical_order_no"]==normalize_us_order_no(obs.broker_order_no))
            at=datetime.fromisoformat(row["submitted_at_utc"])
            part=exact_original(book,symbol=root.symbol,broker_order_no=obs.broker_order_no,requested=2,filled=1,
                 open_qty=1,price=obs.execution_price,submitted_at=at,status="PARTIALLY_FILLED")
            _check(part is not None and item.event.observed_at<=at<book.observed_at and at>leg.terminal_observed_at
                and dg(dict(kind="US_ORIGINAL_NATIVE_SECOND_CANDIDATE_FAKE_BOOK_V1",attempt_id=aid,
                    client_key=proof.client_key,book=book.raw_pages_digest,raw=part["raw"]))==obs.evidence_digest,
                "actual independently retained second partial raw source")
            retained=self._one(c,source,dict(attempt=aid,kind="SECOND_CANCEL_SOURCE"))
            _check(retained is not None and _hash(retained["body"])==retained["digest"]==cancel_proof.proof_digest,
                "actual separately retained exact terminal native source")
            payload=json.loads(retained["body"]);fields=dict(payload)
            for x in ("source_kind","fixture_only","actual_source_authenticated"):fields.pop(x)
            fields["trade_date"]=date.fromisoformat(fields["trade_date"]);fields["observed_at"]=datetime.fromisoformat(fields["observed_at"])
            fields["applied_notional"]=Decimal(fields["applied_notional"])
            cancel=NativeCancelSourceFixture(**fields);witness=cancel_proof.custody_witness
            _check(cancel.valid() and cancel.payload()==payload and cancel.sha256==cancel_proof.proof_digest
                and (cancel.market,cancel.account,cancel.symbol,cancel.epoch,cancel.cycle,cancel.action_key,cancel.attempt_id,cancel.client_key)==
                    ("US",i.account_id,root.symbol,i.trading_epoch_id,i.lifecycle_id,i.action_key,aid,proof.client_key)
                and (cancel.trade_date,cancel.exchange,cancel.broker_order_no,cancel.cancel_order_no)==
                    (i.trade_date,"NASD",obs.broker_order_no,cancel_proof.cancel_order_no)
                and (cancel.requested,cancel.filled,cancel.cancelled,cancel.open_qty)==(2,1,1,0)
                and cancel.ack_digest==ack["proof_digest"] and cancel.receipt_digest==rr["digest"]
                and cancel.applied_notional==obs.execution_price==witness.notional and witness.ack_proof_digest==ack["proof_digest"]
                and cancel.custody_snapshot_id==witness.snapshot_id==d["snapshot_id"] and cancel.custody_revision==witness.revision==d["custody_revision"]+1
                and witness.writer_term==d["term"] and witness.holding==root.initial_holding-leg.filled_qty-1,
                "exact second partial terminal native economics/source/custody witness")
            raw_cancel=json.loads(cancel.raw_pages_json)
            raw_rows=[x for p in raw_cancel["pages"] for x in p["response"]["output"]]
            terminal=FakeBook(proof.scope,cancel.observed_at,cancel.raw_pages_json,cancel.raw_pages_digest,cancel.query_id,cancel.pages,
                             tuple(normalize_us_order_status_row(x) for x in raw_rows))
            self._closed_book(c,terminal,root,buy,leg,obs.broker_order_no,cancel.cancel_order_no)
            _check(book.observed_at<terminal.observed_at<=self.runtime._gate.clock() and exact_terminal_cancel(terminal,symbol=root.symbol,
                broker_order_no=obs.broker_order_no,cancel_order_no=cancel.cancel_order_no,requested=2,filled=1,cancelled=1,
                price=obs.execution_price,submitted_at=at) is not None,"actual original second parent/child complete terminal source")
            if not cancelled:
                curr=self._one(c,g.custody,phys)
                _check(curr is not None and cancel_custody is not None and dict(curr)==dict(cancel_custody)
                    and curr["snapshot_id"]==witness.snapshot_id and curr["revision"]==witness.revision
                    and (curr["holding"],curr["orderable"])==(witness.holding,witness.holding)
                    and curr["uncertain"] is True and curr["uncertain_reason"]=="FILL_REQUIRES_FRESH_CUSTODY",
                    "exact current post-partial pending-cancel custody")
            else:
                row=self._one(c,g.cancel_proofs,dict(attempt_id=aid))
                _check(row is not None and generic_cancel_row_is_source_proof(row=row,source=cancel),
                    "exact original durable second cancel proof")
                ap=self._one(c,econ,dict(settlement_key=key));ee=self._one(c,evd,dict(evidence_id=eid))
                second=StageAttemptTerminalAudit(2,aid,proof.client_key,i.action_key,root.target_digest,leg.terminal_chain_digest(root),
                    i.trade_date,"NASD",obs.broker_order_no,2,1,obs.execution_price,"CANCELLED_PARTIAL_FILL",proof.digest,KIND,
                    proof.event_id,proof.event_digest,item.event.observed_at,at,ack["proof_digest"],dg(dict(journal)),rr["digest"],
                    common_digest(_primitive([dict(ap),dict(ee)])),cancel.sha256,cancel.observed_at,cancel.custody_snapshot_id,cancel.custody_revision,cancel)
                return root,buy,leg,second
        else:raise ValueError("unknown exact active phase")
        return root,buy,leg

    def _book(self,scope,raw):
        _check(raw is not None and _hash(raw["body"])==raw["digest"],"exact retained raw second book")
        data=json.loads(raw["body"]);rows=[x for p in data["pages"] for x in p["response"]["output"]]
        book=FakeBook(scope,datetime.fromisoformat(data["observed_at"]),raw["body"],raw["digest"],data["query"]["query_id"],
             len(data["pages"]),tuple(normalize_us_order_status_row(x) for x in rows))
        _check(verify_book(book) is not None,"exact complete raw book")
        return book

    def _closed_book(self,c,book,root,buy,first,own_number,own_cancel=None):
        # Only the selected exact synthetic order book. Never interpret an
        # unverified full-day account source or ignore unrelated raw rows.
        ack=self._one(c,self.g.ack_bindings,dict(attempt_id=buy.attempt_id))
        rr=self._one(c,self.g.receipts,dict(digest=buy.terminal_receipt_digest))
        _check(ack is not None and rr is not None and rr["state"]=="APPLIED","exact retained original BUY")
        bno=normalize_us_order_no(ack["broker_order_no"])
        expected={normalize_us_order_no(x) for x in (ack["broker_order_no"],first.broker_order_no,first.cancel.cancel_order_no,own_number)}
        if own_cancel is not None:expected.add(normalize_us_order_no(own_cancel))
        rows=verify_book(book)
        _check(rows is not None and len(rows)==len(expected)==(4 if own_cancel is None else 5)
            and {x["canonical_order_no"] for x in rows}==expected and None not in expected,
            "closed exact distinct original/second/cancel native identities")
        br=next(x for x in rows if x["canonical_order_no"]==bno);ob=rr["body"]["observation"]
        _check(br["normalization_result"]=="normalized" and br["broker_operation"]=="ORDER" and br["side"]=="BUY"
            and br["symbol"]==root.symbol and br["exchange"]==ack["exchange"]=="NASD" and br["status"]=="FILLED"
            and all(br[x] is True for x in ("requested_qty_present","filled_qty_present","remaining_qty_present","broker_open_qty_present"))
            and (br["requested_qty"],br["filled_qty"],br["broker_open_qty"])==(buy.quantity,buy.quantity,0)
            and ob["requested_qty"]==ob["cumulative_qty"]==buy.quantity and ob["broker_order_no"]==ack["broker_order_no"]
            and Decimal(br["raw"]["ft_ccld_unpr3"])*buy.quantity==Decimal(str(br["avg_price"]))*buy.quantity==
                Decimal(ob["execution_price"])*buy.quantity==buy.notional
            and br["us_trade_date"]==root.identity.trade_date.isoformat()
            and br["order_timestamp_source"]=="KIS_INQUIRE_CCNL_ORD_DT_ORD_TMD"
            and datetime.fromisoformat(br["submitted_at_utc"])<root.first_event_observed_at,
            "exact original fake native BUY source economics")
        _check(exact_terminal_cancel(book,symbol=root.symbol,broker_order_no=first.broker_order_no,
             cancel_order_no=first.cancel.cancel_order_no,requested=first.requested_qty,filled=first.filled_qty,
             cancelled=first.cancel.cancelled,price=first.cumulative_notional/first.filled_qty,
             submitted_at=first.submitted_at) is not None,"exact retained prior terminal cancel in own book")

    def _same_locked_second(self,c,identity,attempt):
        _check(c.engine is self.g.engine and c.in_transaction(),"same original fixture writer connection")
        g=self.g;key=dict(market="US",account=identity.account_id)
        w=g._locked(c,g.writer,key,"term")
        p=self.stored(c,identity,attempt)
        _check(w is not None and p is not None and self.partial_mode and w["epoch"]==identity.trading_epoch_id
            and w["term"]==json.loads(p.body)["term"],"exact original writer/partial mode")
        inv=g._locked(c,g.custody,dict(**key,symbol=p.symbol),"holding")
        _check(inv is not None,"same original scoped custody lock")
        return p,inv

    def cancel_base(self,c,identity,attempt,proof,custody):
        try:
            p,inv=self._same_locked_second(c,identity,attempt)
            _check(dict(inv)==dict(custody) and custody["symbol"]==p.symbol,"same caller original locked custody")
            root,buy,first=self._active_inventory(c,p,phase="CANCEL",cancel_proof=proof,cancel_custody=inv)
            return first.filled_qty
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,StopIteration,sa.exc.SQLAlchemyError):return None

    def terminal_second(self,c,identity,attempt,cancel_proof):
        """Existing exact cancelled second lineage; read-only, no new claim."""
        try:
            p,inv=self._same_locked_second(c,identity,attempt)
            return self._active_inventory(c,p,phase="TERMINAL",cancel_proof=cancel_proof)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,StopIteration,sa.exc.SQLAlchemyError):return None

    def terminal_second_extended(self,c,identity,attempt,cancel_proof,extension):
        """Private read-only exact terminal prefix inside separately typed third.
        Caller independently re-reads and verifies every own third row."""
        try:
            p,inv=self._same_locked_second(c,identity,attempt)
            return self._active_inventory(c,p,phase="TERMINAL",cancel_proof=cancel_proof,third_extension=extension)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,StopIteration,sa.exc.SQLAlchemyError):return None

    def verify_preio(self,c,identity,attempt,inventory):
        try:
            proof=self.stored(c,identity,attempt)
            if proof is None:return None
            ctx=self.parent._contexts.get(proof.event_id)
            if ctx is None:return None
            d=json.loads(proof.body)
            root,buy,leg=self._active_inventory(c,proof,phase="PREIO")
            _check((inventory["snapshot_id"],inventory["revision"],inventory["holding"],inventory["orderable"])==
                (d["snapshot_id"],d["custody_revision"],d["holding"],d["orderable"]) and inventory["uncertain"] is False
                and _hash(_dump(_fixture_value(ctx)))==d["current_context_digest"],"current active custody/context")
            now=self.runtime._gate.clock()
            dig,observed=self._account(c,identity,inventory,ctx=ctx,now=now)
            _check(dig==d["account_source_digest"] and observed.isoformat()==d["account_source_observed_at"]
                and ctx.now<=now<=proof.deadline and self._current_signal(c,ctx,identity,root,leg,inventory,now)==proof.qty,
                "current active native source/priority")
            fresh=self._active_inventory(c,proof,phase="PREIO")
            _check(fresh==(root,buy,leg) and dict(self._one(c,self.g.custody,dict(market="US",account=identity.account_id,symbol=proof.symbol)))==dict(inventory),"final exact active prefix/custody")
            dig2,observed2=self._account(c,identity,inventory,ctx=ctx,now=self.runtime._gate.clock())
            _check((dig2,observed2)==(dig,observed),"final original account source")
            return proof,ctx
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return None

    def receipt_base(self,c,identity,attempt,receipt,observation,*,first_insert_witness=False):
        """Exact full-only or separate first-partial-only receipt (selected fixture); no third
        leg, no new order authority. Current live quote is irrelevant.
        """
        try:
            proof=self.stored(c,identity,attempt)
            if proof is None or self.partial_mode and first_insert_witness is not True:return None
            root,buy,leg=self._active_inventory(c,proof,phase="RECEIPT",receipt=receipt,observation=observation)
            return leg.filled_qty
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return None
