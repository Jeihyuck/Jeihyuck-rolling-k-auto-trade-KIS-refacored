"""Dedicated isolated KR selective TP1 fake execution fixture, never product.
Explicit NEW proof kind and exact immutable target/attempt binding. Original
native order handoff, writer/quantity/stage/quote gates and settlement remain.
No generic V2 spoof or candidate retries. Scoped test hooks only.
"""
from contextlib import ExitStack,contextmanager
from contextvars import ContextVar
from dataclasses import dataclass,fields
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json
from unittest.mock import patch
import sqlalchemy as sa
from tp1_common_target_fixture_registry import FixtureRegistry,FixtureDecision,key_for,dump,digest
from trader.compact_core_v4.kr_pb1_native_proposal import KRProtectionProof,propose_pb1_protection,kr_proof_digest
from trader.compact_core_v4.kr_tp_stage_ledger import KRStageGuard,read_stage_ledger,stage_identity
from trader.compact_core_v4.decision_payload import decode,encode,event_identity
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.native_quote_generation_fence import NativeQuoteGenerationFence
from trader.compact_core_v4.kr_ack_evidence import KRSubmitIntent
from trader.compact_core_v4.decision_reservation_handoff import HandoffResult
from trader.compact_core_v4.reservation_gateway import ReservationResult
from trader.compact_core_v4.preio_fence import IsolatedPreIOFence,FakeTransport
from trader.compact_core_v4.kr_receipt_runtime import IsolatedKRReceiptRuntime
from trader.compact_core_v4.settlement_inbox import IsolatedSettlementInbox,_decode_sell_receipt
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.settlement.core import SettlementConflict
from trader.execution_state import SemanticActionIdentity

KIND="KR_PB1_NATIVE_SELECTIVE_TP1_FIXTURE_V1"
ROOT="SELL:KR_TAKE_PROFIT_TP1:KR_US_TP1"
SAFETY=("EXIT_HARD_STOP","KR_PB1_SOFT_STOP_3PCT")
PROOF_FIELDS={"kind","action_key","cycle","native_lifecycle","portfolio_epoch","symbol","event_id","event_digest",
    "holding","orderable","qty","reason","stage","order_type","quote_deadline","policy_digest","contract_sha","stage_ledger_digest",
    "fixture_only","real_order_authorized","candidate_contract_sha","target_digest","target_enrollment_digest","original_buy_receipt_digest",
    "first_event_id","first_event_digest","first_decision_price","prior_stop_delta_sha","legacy_proposal","legacy_proposal_digest",
    "native_tick_id","attempt_id","client_key","custody_snapshot_id","writer_term"}

class FixtureFinalFence(RuntimeError):pass

def need(ok):
    if not ok:raise ValueError("fixture typed selective TP1 guard unproven")

@dataclass(frozen=True,kw_only=True)
class KRSelectiveTP1FixtureProof(KRProtectionProof):
    candidate_contract_sha:str
    target_digest:str
    target_enrollment_digest:str
    original_buy_receipt_digest:str
    first_event_id:str
    first_event_digest:str
    first_decision_price:str
    prior_stop_delta_sha:str
    legacy_proposal_json:str
    legacy_proposal_digest:str
    native_tick_id:str
    attempt_id:str
    client_key:str
    custody_snapshot_id:str
    writer_term:int
    def payload(self):
        return super().payload()|dict(kind=KIND,fixture_only=True,real_order_authorized=False,
            candidate_contract_sha=self.candidate_contract_sha,target_digest=self.target_digest,target_enrollment_digest=self.target_enrollment_digest,
            original_buy_receipt_digest=self.original_buy_receipt_digest,first_event_id=self.first_event_id,first_event_digest=self.first_event_digest,
            first_decision_price=self.first_decision_price,prior_stop_delta_sha=self.prior_stop_delta_sha,
            legacy_proposal=json.loads(self.legacy_proposal_json),legacy_proposal_digest=self.legacy_proposal_digest,
            native_tick_id=self.native_tick_id,attempt_id=self.attempt_id,client_key=self.client_key,custody_snapshot_id=self.custody_snapshot_id,writer_term=self.writer_term)


class KRSelectiveFakeFixture:
    """Only this scratch fixture selected original BUY/stop/TP1 cycle."""
    proof_type=KRSelectiveTP1FixtureProof
    proof_fields=PROOF_FIELDS

    def __init__(self,fx):
        self.fx=fx;self.rt=fx.rt;self.g=fx.g;self.registry=fx.registry
        self.scope=fx.scope;self.symbol=fx.symbol;self.buy_identity=fx.ident
        self.identity=stage_identity(self.scope,self.buy_identity.lifecycle_id,"TP1")
        self.legacy_call=ContextVar("kr_fixture_legacy_call",default=None)
        self.safety_call=ContextVar("kr_fixture_safety_call",default=None)
        self.explicit_call=ContextVar("kr_fixture_explicit_call",default=None)
        self.meta=sa.MetaData()
        self.bindings=sa.Table("cc_v4_fixture_kr_selective_attempt_binding",self.meta,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("body",sa.Text,nullable=False),
            sa.Column("digest",sa.String(64),nullable=False))
        self.meta.create_all(self.g.engine)
        self.preio=TypedFixturePreIO(self)
        self.receipts=TypedFixtureReceipt(self)
        self._installed=False

    def selected(self,identity,symbol):
        return (isinstance(identity,SemanticActionIdentity) and symbol==self.symbol and identity.market=="KR"
            and identity.account_id==self.buy_identity.account_id and identity.strategy_owner=="PB1"
            and identity.lifecycle_id==self.buy_identity.lifecycle_id)

    @contextmanager
    def installed(self):
        """Scope all fixture-specific entry guards to this one isolated runtime."""
        need(not self._installed);self._installed=True
        rt=self.rt;g=self.g;original_runtime=rt.reserve_pb1_protection
        original_handoff=rt._sell.reserve_then_complete;original_gateway=g.reserve_sell
        original_legacy_arm=rt._sell_fence.arm
        def legacy_runtime(claim,**kw):
            if claim.scope!=self.scope or claim.item.event.symbol!=self.symbol:return original_runtime(claim,**kw)
            token=self.legacy_call.set(claim)
            try:return original_runtime(claim,**kw)
            finally:self.legacy_call.reset(token)
        def handoff(claim,**kw):
            ident=kw["identity"];symbol=claim.item.event.symbol
            if not self.selected(ident,symbol):return original_handoff(claim,**kw)
            proof=kw.get("_kr_native_proof");explicit=self.explicit_call.get()
            if (explicit is not None and claim==explicit["claim"] and proof is explicit["proof"]
                    and kw.get("_kr_stage_guard") is explicit["guard"]):return original_handoff(claim,**kw)
            if (self.legacy_call.get()==claim and type(proof) is KRProtectionProof
                    and proof.reason in SAFETY and proof.identity==ident and proof.event_id==claim.identity
                    and proof.event_digest==encode(claim.item)[1]):
                token=self.safety_call.set(proof)
                try:return original_handoff(claim,**kw)
                finally:self.safety_call.reset(token)
            return HandoffResult("FIXTURE_SELECTED_TYPED_TP1_ONLY",kw["attempt_id"])
        def gateway(**kw):
            ident=kw["identity"];symbol=kw["symbol"];attempt=kw["attempt_id"]
            if not self.selected(ident,symbol):return original_gateway(**kw)
            explicit=self.explicit_call.get();safety=self.safety_call.get()
            if (safety is not None and type(safety) is KRProtectionProof and safety.reason in SAFETY
                    and safety.identity==ident and safety.qty==kw["qty"]):return original_gateway(**kw)
            if explicit is None:return ReservationResult("FIXTURE_SELECTED_TYPED_TP1_ONLY",attempt)
            try:
                proof=explicit["proof"];c=kw["_conn"]
                need(type(proof) is self.proof_type and ident==self.identity==proof.identity
                    and self.scope==kw["scope"] and attempt==proof.attempt_id and kw["client_order_key"]==proof.client_key
                    and kw["qty"]==proof.qty and kw.get("_kr_stage_guard") is explicit["guard"] and c is not None and c.engine is g.engine
                    and kw["writer_term"]==explicit["claim"].term==proof.writer_term and kw["custody_snapshot_id"]==explicit["snapshot"]==proof.custody_snapshot_id)
                # Original lane lock is already held by original handoff.
                # Acquire the same writer/custody locks before checking typed target.
                inv=self.registry._lock_inventory(c,self.symbol,self.scope,self.key(),kw["writer_term"])
                need(inv is not None and inv["snapshot_id"]==kw["custody_snapshot_id"]
                     and (inv["holding"],inv["orderable"])==(proof.holding,proof.orderable))
                body,buy,retained=self.target(c)
                need(retained.digest==proof.target_digest and self._target_matches(proof.payload(),body,buy,retained.digest))
                d=self.decision_from_target(body)
                self.verify_selected_current(c,buy,proof,d,explicit)
                need(self.current(explicit["claim"].item,datetime.fromisoformat(proof.quote_deadline),inv))
            except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
                return ReservationResult("FIXTURE_SELECTED_TARGET_GUARD_DENIED",attempt)
            out=original_gateway(**kw)
            if out.status=="RESERVED_NOT_DISPATCH_AUTHORIZED":
                binding=self.binding_body(proof.payload(),kr_proof_digest(proof.payload()))
                c.execute(self.bindings.insert().values(attempt_id=attempt,body=dump(binding),digest=digest(binding)))
                if explicit["after"] is not None:explicit["after"]()
                if not self.current(explicit["claim"].item,datetime.fromisoformat(proof.quote_deadline),inv):
                    raise FixtureFinalFence("fixture reserve final current quote")
            return out
        def legacy_arm(**kw):
            if self.selected(kw.get("identity"),kw.get("symbol")):
                if not self._legacy_safety_outcome(kw["identity"],kw["attempt_id"]):return None
            return original_legacy_arm(**kw)
        def lower_guard(method):
            original=getattr(rt.receipts.sell,method)
            def guarded(*args,**kw):
                identity=kw.get("identity",args[0] if args and isinstance(args[0],SemanticActionIdentity) else None)
                symbol=kw.get("symbol")
                if self.selected(identity,symbol) and not self._legacy_safety_outcome(identity,kw.get("attempt_id")):
                    raise SettlementConflict("FIXTURE_SELECTED_NATIVE_RECEIPT_REQUIRES_NEW_KIND")
                return original(*args,**kw)
            return guarded
        original_drain=rt.receipts.sell.drain
        def legacy_drain(d,*a,**kw):
            with g.engine.connect() as c:r=c.execute(sa.select(g.receipts).where(g.receipts.c.digest==d)).mappings().one_or_none()
            if r is not None:
                _,ident,_,attempt,physical=_decode_sell_receipt(r,d)
                if self.selected(ident,physical["symbol"]) and not self._legacy_safety_outcome(ident,attempt):
                    raise SettlementConflict("FIXTURE_SELECTED_NATIVE_RECEIPT_REQUIRES_NEW_KIND")
            return original_drain(d,*a,**kw)
        try:
            with ExitStack() as stack:
                stack.enter_context(patch.object(rt,"reserve_pb1_protection",side_effect=legacy_runtime))
                stack.enter_context(patch.object(rt._sell,"reserve_then_complete",side_effect=handoff))
                stack.enter_context(patch.object(g,"reserve_sell",side_effect=gateway))
                stack.enter_context(patch.object(rt._sell_fence,"arm",side_effect=legacy_arm))
                for m in ("bind_ack","bind_kr_original_ack","recover_kr_historical_ack","receive"):
                    stack.enter_context(patch.object(rt.receipts.sell,m,side_effect=lower_guard(m)))
                stack.enter_context(patch.object(rt.receipts.sell,"drain",side_effect=legacy_drain))
                yield self
        finally:self._installed=False

    @staticmethod
    def _safety_action(p):
        from trader.kr.pb1_stability import normalize_sell_reason_family
        return f"SELL:{normalize_sell_reason_family(p['reason'])}:{p['stage']}"

    def _legacy_safety_outcome(self,identity,attempt):
        with self.g.engine.connect() as c:
            r=c.execute(sa.select(self.rt._sell.outcomes).where(self.rt._sell.outcomes.c.attempt_id==attempt,
                self.rt._sell.outcomes.c.action_key==identity.action_key)).mappings().one_or_none()
        p=r["native_kr_proof"] if r else None
        return (isinstance(p,dict) and p.get("kind")=="KR_PB1_NATIVE_PROTECTION_V2" and p.get("reason") in SAFETY
            and self._safety_action(p)==identity.action and p.get("action_key")==identity.action_key
            and p.get("cycle")==identity.lifecycle_id and p.get("symbol")==self.symbol
            and p.get("event_id")==r["identity"] and p.get("event_digest")==r["digest"] and p.get("qty")==r["qty"]
            and kr_proof_digest(p)==r["native_kr_proof_digest"])

    def verify_selected_current(self,c,buy,proof,d,explicit):
        pair=self.registry.verify_current_prior(c,enrollment=buy,claim=explicit["claim"],holdings=explicit["holdings"],decision=d)
        delta=self.registry._bound_prior(text=d.classifier_evidence,buy=buy,item=explicit["claim"].item,
            holding=proof.holding,orderable=proof.orderable,target=proof.qty,reason=d.reason,classification=d.classification,pair=pair)
        self.registry._complete_fixture_closure(c,buy,delta)
        need(self.registry.verify_current_target(d,claim=explicit["claim"],holdings=explicit["holdings"],enrollment=buy) is True)

    def proof_specific_args(self,ev):
        return {"prior_stop_delta_sha":ev["prior_stop_delta_sha"]}

    def mode_matches(self,p,b,ev):
        return (p["prior_stop_delta_sha"]==ev["prior_stop_delta_sha"]
            and p["qty"]==b["target_qty"]==p["holding"]==b["holding"]==p["orderable"]==b["orderable"])

    def legacy_qty_matches(self,legacy,p):
        return 0<legacy["qty"]<p["qty"]

    def complete_preio_roots(self,c,p,r,j):
        # Original writer/custody/reservation/action locks held by base
        # PreIO._check. link() has independently verified exact own root
        # attempt/outcome/sidecar and (when armed) original journal.
        b,buy,retained=self.target(c);g=self.g;rt=self.rt
        delta=json.loads(b["classifier_evidence"])["prior_stop_delta"]
        attempt=p["attempt_id"]
        own=[(g.actions,"action_key",self.identity.action_key),(g.attempts,"attempt_id",attempt),
             (g.reservations,"attempt_id",attempt),(rt._sell.outcomes,"attempt_id",attempt)]
        if j is not None:own.append((g.dispatch_journal,"attempt_id",attempt))
        else:need(c.execute(sa.select(g.dispatch_journal.c.attempt_id).where(g.dispatch_journal.c.attempt_id==attempt)).first() is None)
        for table,col,key in own:
            need(c.execute(sa.select(table.c[col]).where(table.c[col]==key)).scalars().all()==[key])
        need(c.execute(sa.select(self.bindings.c.attempt_id).limit(2)).scalars().all()==[attempt])
        need(len(c.execute(sa.select(self.registry.targets).limit(2)).all())==1)
        need(c.execute(sa.select(self.fx.probe.table.c.attempt_id).limit(2)).scalars().all()==[buy.context.attempt_id])
        # Reuse original shared semantic closure. Remove ONLY own verified
        # exact candidate rows, not all rows for a symbol/cycle. Orphan raw
        # journal/outcome/attempt alias/receipt/econ/cash/cancel stays visible.
        self.registry._complete_fixture_closure(ClosedPriorRootsReadOnly(c,own),buy,delta)

    def key(self):return key_for(self.scope,self.symbol,self.buy_identity.lifecycle_id)

    def target(self,c):
        key=self.key();projection,buy=self.registry._native_projection(c,key);need(projection is not None and buy is not None)
        row=FixtureRegistry._row(self.registry,c,self.registry.targets,key);need(row is not None)
        retained=self.registry._verified_target(c,row,key,projection)
        need(retained is not None and retained.order_authorized is False)
        b=json.loads(retained.body)
        need(b["classification"]=="FULL" and b["reason"]=="SAME_CYCLE_PRIOR_PARTIAL_STOP_FILLED"
            and b["target_qty"]==b["holding"]==b["orderable"]>0 and b["contract_sha"]==buy.candidate_sha)
        return b,buy,retained

    def decision_from_target(self,b):
        return FixtureDecision(b["contract_sha"],b["target_qty"],Decimal(b["decision_price"]),b["price_field"],
            b["classification"],b["reason"],b["classifier_evidence"],b["classifier_digest"])

    def current(self,item,deadline,custody=None):
        try:
            now=self.rt._protection.clock()
            if not (self.rt._protection.window.allows(item.event.scope,Lane.PB1_PROTECTION,now)
                    and item.event.observed_at<=now<=deadline and self.rt._native_quote_fence.current(item.event)):return False
            q=self.fx.ws_gate.read(item.event.scope,self.symbol,now=now,max_source_age=timedelta(seconds=5),
                max_observed_age=timedelta(seconds=5),require_two_sided=True,require_exchange_clock=True)
            if q!=item.quote:return False
            if custody is not None and str(custody["snapshot_id"]).startswith("account-balance-"):
                observed=datetime.fromisoformat(custody["account_source_proof"]["observed"])
                if not observed<=now<observed+timedelta(seconds=30):return False
            return True
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def native_args(self,claim,hp,pos,tick,other):
        return dict(holdings=hp,position=pos,contract=self.fx.base,stage_states={},native_tick_id=tick,
            native_mark=float(claim.item.quote.bid),native_price_field="bid",max_quote_age=timedelta(seconds=5),
            verified_quote_owner=True,verified_native_policy=True,verified_stage_state=True,unresolved_sell=False,
            other_safety_exit=other,order_type="MARKET")

    def legacy_proposal(self,claim,hp,pos,tick,other=False):
        args=self.native_args(claim,hp,pos,tick,other)
        initial=propose_pb1_protection(claim.item,now=self.rt._protection.clock(),**args)
        if initial.status!="KR_NATIVE_EXACT_STAGE_LEDGER_REQUIRED":return initial,None
        with self.g.engine.connect() as c:ledger=read_stage_ledger(c,self.g,scope=self.scope,symbol=self.symbol,
            cycle=self.buy_identity.lifecycle_id,native_lifecycle=pos["position_lifecycle_id"],portfolio_epoch=pos["portfolio_epoch_id"],
            contract_sha=self.fx.base["sha256"],outcomes=self.rt._sell.outcomes,events=self.rt._inbox.events,include_runner=True)
        if ledger.status!="KR_NATIVE_STAGE_LEDGER_VERIFIED" or ledger.next_stage!="TP1" or ledger.states:return initial,None
        actual=propose_pb1_protection(claim.item,now=self.rt._protection.clock(),**(args|{"stage_states":ledger.states,"stage_ledger_digest":ledger.digest}))
        if actual.proof is None:return actual,None
        guard=KRStageGuard(self.scope,self.symbol,self.buy_identity.lifecycle_id,pos["position_lifecycle_id"],pos["portfolio_epoch_id"],
            self.fx.base["sha256"],ledger.digest,"TP1",self.rt._sell.outcomes,self.rt._inbox.events,True)
        return actual,guard

    def reserve(self,claim,hp,pos,snapshot,*,tick="candidate-native-tp1",attempt="candidate-tp1",client="key-candidate-tp1",other=False,after=None):
        need(self._installed)
        legacy,guard=self.legacy_proposal(claim,hp,pos,tick,other)
        p=legacy.proof
        if type(p) is not KRProtectionProof or p.identity!=self.identity or p.stage!="KR_US_TP1" or guard is None:
            return HandoffResult("FIXTURE_NATIVE_PRIORITY_OR_THRESHOLD_NOT_TP1:"+legacy.status,attempt)
        try:
            with self.g.engine.connect() as c:b,buy,retained=self.target(c)
            e=json.loads(b["classifier_evidence"])
            need(claim.identity==b["event_id"] and encode(claim.item)[1]==b["event_digest"]
                and p.holding==b["holding"] and p.orderable==b["orderable"] and p.qty>0 and b["snapshot_id"]==snapshot
                and self.current(claim.item,datetime.fromisoformat(p.quote_deadline)))
            args={f.name:getattr(p,f.name) for f in fields(KRProtectionProof)};args["qty"]=b["target_qty"]
            proof=self.proof_type(**args,candidate_contract_sha=buy.candidate_sha,target_digest=retained.digest,
                target_enrollment_digest=b["enrollment_digest"],original_buy_receipt_digest=buy.receipt_digest,
                first_event_id=b["event_id"],first_event_digest=b["event_digest"],first_decision_price=b["decision_price"],
                **self.proof_specific_args(e),legacy_proposal_json=dump(p.payload()),
                legacy_proposal_digest=kr_proof_digest(p.payload()),native_tick_id=tick,attempt_id=attempt,client_key=client,
                custody_snapshot_id=snapshot,writer_term=claim.term)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):
            return HandoffResult("FIXTURE_SELECTED_TARGET_GUARD_DENIED",attempt)
        payload=dict(claim=claim,holdings=hp,proof=proof,guard=guard,snapshot=snapshot,after=after)
        token=self.explicit_call.set(payload)
        try:
            return self.rt._sell.reserve_then_complete(claim,identity=self.identity,attempt_id=attempt,client_order_key=client,
                qty=proof.qty,writer_term=claim.term,custody_snapshot_id=snapshot,verified_fresh_custody=True,
                _kr_native_proof=proof,_kr_stage_guard=guard)
        except FixtureFinalFence:return HandoffResult("FIXTURE_FINAL_NATIVE_QUOTE_FENCED",attempt)
        finally:self.explicit_call.reset(token)

    def _target_matches(self,p,b,buy,td):
        try:
            ev=json.loads(b["classifier_evidence"])
            return (set(p)==self.proof_fields and p["kind"]==KIND and p["fixture_only"] is True and p["real_order_authorized"] is False
                and p["action_key"]==self.identity.action_key and p["cycle"]==self.buy_identity.lifecycle_id and p["symbol"]==self.symbol
                and p["reason"]=="KR_TAKE_PROFIT_TP1" and p["stage"]=="KR_US_TP1"
                and p["candidate_contract_sha"]==buy.candidate_sha==b["contract_sha"] and p["target_digest"]==td
                and p["target_enrollment_digest"]==b["enrollment_digest"] and p["original_buy_receipt_digest"]==buy.receipt_digest
                and p["first_event_id"]==p["event_id"]==b["event_id"] and p["first_event_digest"]==p["event_digest"]==b["event_digest"]
                and p["first_decision_price"]==b["decision_price"] and self.mode_matches(p,b,ev)
                and p["custody_snapshot_id"]==b["snapshot_id"] and type(p["writer_term"]) is int and p["writer_term"]>0
                and p["contract_sha"]==json.loads(buy.binding_json)["legacy_sha"] and p["native_lifecycle"]==self.fx.fixture_native_lifecycle
                and p["portfolio_epoch"]==buy.context.native_kr_buy_proof["portfolio_epoch_id"] and p["order_type"]=="MARKET")
        except (ValueError,TypeError,KeyError,AttributeError):return False

    @staticmethod
    def binding_body(p,pdg):
        return dict(kind=KIND,fixture_only=True,real_order_authorized=False,attempt_id=p["attempt_id"],client_key=p["client_key"],
            action_key=p["action_key"],target_digest=p["target_digest"],candidate_contract_sha=p["candidate_contract_sha"],
            original_buy_receipt_digest=p["original_buy_receipt_digest"],target_enrollment_digest=p["target_enrollment_digest"],
            first_event_id=p["event_id"],first_event_digest=p["event_digest"],prior_stop_delta_sha=p["prior_stop_delta_sha"],
            qty=p["qty"],native_proof_digest=pdg,custody_snapshot_id=p["custody_snapshot_id"],writer_term=p["writer_term"])

    def link(self,c,identity,symbol,attempt,*,require_journal):
        return self._link(c,identity,symbol,attempt,require_journal=require_journal,historical_cancel=False)

    def _link(self,c,identity,symbol,attempt,*,require_journal,historical_cancel):
        """Exact retained candidate lineage, not a proof of current price/custody.
        Caller preIO/receipt path owns original writer locks; read-only facade
        validation before locked native method does not create authority.
        """
        need(self.selected(identity,symbol) and identity==self.identity and identity.action==ROOT)
        g=self.g;rt=self.rt
        def one(t,**kw):return c.execute(sa.select(t).where(g._where(t,kw))).mappings().one_or_none()
        bound=one(self.bindings,attempt_id=attempt);out=one(rt._sell.outcomes,attempt_id=attempt)
        need(bound is not None and out is not None)
        p=out["native_kr_proof"];pdg=out["native_kr_proof_digest"]
        b,buy,retained=self.target(c)
        need(type(p) is dict and kr_proof_digest(p)==pdg and self._target_matches(p,b,buy,retained.digest)
            and p["attempt_id"]==attempt and p["client_key"]==out["client_key"] and p["qty"]==out["qty"]
            and out["action_key"]==identity.action_key and out["identity"]==p["event_id"] and out["digest"]==p["event_digest"]
            and out["native_quote_deadline"]==p["quote_deadline"]
            and out["native_quote_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(p["event_id"],p["event_digest"],identity.action_key,attempt,p["quote_deadline"])
            and dump(self.binding_body(p,pdg))==bound["body"] and digest(self.binding_body(p,pdg))==bound["digest"])
        ev=one(rt._inbox.events,identity=p["event_id"])
        need(ev is not None and ev["state"]=="DONE" and ev["digest"]==p["event_digest"] and ev["symbol"]==symbol)
        item=decode(ev["payload"],ev["digest"])
        need(event_identity(item)==p["event_id"] and item.event.scope==self.scope and item.lane is Lane.PB1_PROTECTION)
        # The native pristine stage chain is deterministic and is checked
        # by original KRStageGuard before reserve. Replay the exact canonical
        # empty-predecessor digest, not a caller-rehashed arbitrary value.
        stage_seed=[self.scope.market,self.scope.account,self.scope.epoch,symbol,identity.lifecycle_id,
            p["native_lifecycle"],p["portfolio_epoch"],p["contract_sha"]]
        empty_stage_digest=sha256(json.dumps(stage_seed+[[]],sort_keys=True,separators=(",",":")).encode()).hexdigest()
        need(p["stage_ledger_digest"]==empty_stage_digest)
        legacy=p["legacy_proposal"]
        need(type(legacy) is dict and legacy["kind"]=="KR_PB1_NATIVE_PROTECTION_V2"
            and kr_proof_digest(legacy)==p["legacy_proposal_digest"] and legacy["stage_ledger_digest"]==p["stage_ledger_digest"]
            and legacy["quote_deadline"]==p["quote_deadline"] and legacy["policy_digest"]==p["policy_digest"]
            and self.legacy_qty_matches(legacy,p))
        # Original historical position/quantity fixture replay (not today's
        # custody): original native stage guard was verified under writer.
        historical_hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,symbol,b["holding"],b["orderable"]),),
            ledger_rows=(OwnershipWitness(self.scope,symbol,"PB1",identity.lifecycle_id,b["holding"]),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        pos=self.fx.position(b["holding"])
        replay=propose_pb1_protection(item,holdings=historical_hp,position=pos,contract=json.loads(buy.binding_json)["base_payload"],
            stage_states={},native_tick_id=p["native_tick_id"],native_mark=float(item.quote.bid),native_price_field="bid",
            now=item.event.observed_at,max_quote_age=timedelta(seconds=5),verified_quote_owner=True,verified_native_policy=True,
            verified_stage_state=True,unresolved_sell=False,other_safety_exit=False,order_type="MARKET",
            stage_ledger_digest=p["stage_ledger_digest"])
        need(type(replay.proof) is KRProtectionProof and replay.proof.payload()==legacy)
        return self._linked_attempt_state(c,identity,symbol,attempt,p,item,require_journal=require_journal,historical_cancel=historical_cancel)

    def _linked_attempt_state(self,c,identity,symbol,attempt,p,item,*,require_journal,historical_cancel,verified_stage_scope=None):
        """Exact original native attempt/journal matrix, used by explicit typed fixture paths."""
        g=self.g;scope=self.scope if verified_stage_scope is None else verified_stage_scope
        from trader.compact_core_v4.decision_events import Scope
        need(type(scope) is Scope and scope.market==self.scope.market and scope.account==self.scope.account
            and scope.epoch==self.scope.epoch and identity.trade_date==scope.trading_date and item.event.scope==scope)
        def one(t,**kw):return c.execute(sa.select(t).where(g._where(t,kw))).mappings().one_or_none()
        r=one(g.reservations,attempt_id=attempt);a=one(g.actions,action_key=identity.action_key);t=one(g.attempts,attempt_id=attempt)
        need(r is not None and a is not None and t is not None and r["market"]=="KR" and r["account"]==identity.account_id
            and r["symbol"]==symbol and r["action_key"]==t["action_key"]==identity.action_key and r["client_key"]==t["client_order_key"]==p["client_key"]
            and r["requested"]==a["target_qty"]==t["requested_qty"]==p["qty"] and t["attempt_no"]==1 and r["writer_term"]==p["writer_term"]
            and a["env"]=="practice" and a["market"]=="KR" and a["account_id"]==identity.account_id
            and a["strategy_owner"]=="PB1" and a["trading_epoch_id"]==scope.epoch and a["trade_date"]==scope.trading_date
            and a["action"]==identity.action and a["lifecycle_id"]==identity.lifecycle_id and a["action_instance"] is None
            and a["filled_qty_before_attempt"]==0 and 0<=r["filled"]<=r["requested"]
            and c.execute(sa.select(g.attempts.c.attempt_id).where(g.attempts.c.action_key==identity.action_key)).scalars().all()==[attempt])
        # Native claim state semantics are NOT interchangeable: CREATED
        # reservation zero is not authoritative fill zero; possible-send
        # UNRESOLVED has NULL native action total and remainder, until actual
        # original ACK establishes zero. Partial/full positive are exact.
        n=r["filled"];target=r["requested"];state=t["attempt_state"]
        active=r["terminal"] is False and a["active_attempt_id"]==attempt
        if state=="CREATED":
            need(active and n==0 and t["cumulative_filled_qty"] is None and t["authoritative"] is False
                 and a["action_state"]=="IN_FLIGHT" and a["cumulative_filled_qty"]==0 and a["remaining_target_qty"]==target
                 and r["native_economics_mode"] is None)
        elif state=="UNRESOLVED":
            need(active and n==0 and t["cumulative_filled_qty"] is None and t["authoritative"] is False
                 and a["action_state"]=="UNCERTAIN" and a["cumulative_filled_qty"] is None and a["remaining_target_qty"] is None
                 and r["native_economics_mode"] is None)
        elif state=="ACKED":
            need(active and n==0 and t["cumulative_filled_qty"]==0 and t["authoritative"] is True
                 and a["action_state"]=="IN_FLIGHT" and a["cumulative_filled_qty"]==0 and a["remaining_target_qty"]==target
                 and r["native_economics_mode"] in (None,"KR_EXACT_CUMULATIVE_V1"))
        elif state=="PARTIALLY_FILLED":
            need(active and 0<n<target and t["authoritative"] is True and t["cumulative_filled_qty"]==n
                 and a["action_state"]=="PARTIALLY_SATISFIED" and a["cumulative_filled_qty"]==n and a["remaining_target_qty"]==target-n
                 and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1")
        elif state=="FILLED":
            need(r["terminal"] is True and n==target and t["authoritative"] is True and t["cumulative_filled_qty"]==n
                 and a["action_state"]=="SATISFIED" and a["cumulative_filled_qty"]==n and a["remaining_target_qty"]==0 and a["active_attempt_id"] is None
                 and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1")
        elif state=="CANCELLED_PARTIAL_FILL" and historical_cancel is True and require_journal is True:
            # Only the separate read-only cancel auditor calls this. All
            # existing pre-I/O, receipt, and stage code uses link() above.
            need(r["terminal"] is True and 0<n<target and t["authoritative"] is True and t["cumulative_filled_qty"]==n
                 and a["action_state"]=="PARTIALLY_SATISFIED" and a["cumulative_filled_qty"]==n
                 and a["remaining_target_qty"]==target-n and a["active_attempt_id"] is None
                 and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1")
        else:raise ValueError("fixture first candidate unsupported attempt state")
        cancel=c.execute(sa.select(g.cancel_proofs.c.attempt_id).where(g.cancel_proofs.c.attempt_id==attempt)).scalars().all()
        need((state=="CANCELLED_PARTIAL_FILL" and historical_cancel is True and cancel==[attempt])
             or (historical_cancel is False and not cancel))
        j=one(g.dispatch_journal,attempt_id=attempt)
        if require_journal:
            need(j is not None and j["status"] in ("POSSIBLE_SEND","FAKE_ACK_OBSERVED","FAKE_ACK_LOST")
                and j["action_key"]==identity.action_key and j["writer_term"]==r["writer_term"]==p["writer_term"]
                and j["snapshot_id"]==p["custody_snapshot_id"] and type(j["kr_native_intent"]) is dict)
            intent=j["kr_native_intent"];submitted=datetime.fromisoformat(intent["submitted_at"])
            need(KRSubmitIntent(p["portfolio_epoch"],p["order_type"],submitted).freeze(identity=identity,symbol=symbol,
                attempt_id=attempt,client_key=p["client_key"],requested_qty=p["qty"])==intent
                and item.event.observed_at<=submitted<=datetime.fromisoformat(p["quote_deadline"]))
        return p,item,r,j


class ClosedPriorRootsReadOnly:
    """Only the exact shared common bounded SELECT may omit exact known own
    candidate root PK. All other tables, including ACK/receipt/evidence/cash,
    remain completely unfiltered. Never mutate, hide an alias, or reuse for
    a production account. The own root is separately checked under locks.
    """
    def __init__(self,conn,exclude):
        self.conn=conn;self.exclude=exclude
    def execute(self,stmt,*args,**kw):
        need(getattr(stmt,"is_select",False) is True)
        froms=stmt.get_final_froms()
        matches=[(table,col,value) for table,col,value in self.exclude if len(froms)==1 and froms[0] is table]
        if matches:
            table,col,_=matches[0]
            # Exact all-column bounded single-table inventory only; every
            # distinct PK was independently verified before projection.
            need(all(t is table and k==col for t,k,v in matches)
                and len({v for t,k,v in matches})==len(matches)
                and not stmt._where_criteria and stmt._limit_clause is not None
                and tuple(stmt.selected_columns.keys())==tuple(table.c.keys()))
            values=[v for t,k,v in matches]
            stmt=stmt.where(table.c[col]!=values[0] if len(values)==1 else table.c[col].notin_(values))
        return self.conn.execute(stmt,*args,**kw)

class TypedFixturePreIO(IsolatedPreIOFence):
    def __init__(self,x):
        self.x=x;rt=x.rt;self.checked=ContextVar("kr_typed_preio_checked",default=None)
        super().__init__(x.g,kr_session_gate=rt._protection,native_quote_fence=rt._native_quote_fence,
            native_outcomes=rt._sell.outcomes,native_events=rt._inbox.events)
    def _check(self,conn,scope,identity,symbol,attempt,term,snapshot,kr_expected_custody=None,kr_infinite_stage=None):
        checked=super()._check(conn,scope,identity,symbol,attempt,term,snapshot,kr_expected_custody,kr_infinite_stage)
        if checked is None:return None
        try:
            t,custody,_=checked
            p,item,r,j=self.x.link(conn,identity,symbol,attempt,require_journal=t["attempt_state"]!="CREATED")
            need(kr_expected_custody==(p["holding"],p["orderable"]) and r["writer_term"]==term==p["writer_term"] and snapshot==p["custody_snapshot_id"])
            self.x.complete_preio_roots(conn,p,r,j)
            deadline=datetime.fromisoformat(p["quote_deadline"])
            need(self.x.current(item,deadline,custody))
            self.checked.set((item,deadline,custody))
            return checked
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return None
    @contextmanager
    def final_local_guard(self):
        # Native original late account-source SELECT remains. A local exact
        # quote/session/deadline and original already verified custody clock
        # sample AFTER that SQL cannot become false BALANCE_NO_TRANSPORT.
        from trader.compact_core_v4 import balance_custody_evidence as bm
        original=bm.account_balance_current;token=self.checked.set(None)
        def after(*a,**kw):
            valid=original(*a,**kw);checked=self.checked.get()
            if valid and (checked is None or not self.x.current(*checked)):
                raise FixtureFinalFence("fixture late final native quote/session/custody clock")
            return valid
        try:
            with patch.object(bm,"account_balance_current",side_effect=after):yield
        finally:self.checked.reset(token)
    def arm(self,*args,**kwargs):return None
    def dispatch_fake(self,*args,**kwargs):return "FIXTURE_DEDICATED_DISPATCH_ONLY"
    def arm_selected(self,attempt,snapshot):
        x=self.x
        try:
            with x.g.engine.connect() as c:p,item,r,_=x.link(c,x.identity,x.symbol,attempt,require_journal=False)
            with self.final_local_guard():
                return super().arm(scope=x.scope,identity=x.identity,symbol=x.symbol,attempt_id=attempt,
                    writer_term=r["writer_term"],custody_snapshot_id=snapshot,verified_fresh_quote=True,
                    kr_intent=KRSubmitIntent(p["portfolio_epoch"],p["order_type"],x.rt._protection.clock()),
                    kr_quote_deadline=datetime.fromisoformat(p["quote_deadline"]),kr_expected_custody=(p["holding"],p["orderable"]))
        except (FixtureFinalFence,ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError):return None
    def dispatch_selected(self,permit,transport):
        if type(transport) is not FakeTransport:return "PERMIT_INVALID"
        try:
            with self.final_local_guard():return super().dispatch_fake(permit,transport,verified_fresh_quote=True)
        except FixtureFinalFence:return "FIXTURE_FINAL_NATIVE_QUOTE_FENCED"


class TypedFixtureSettlement(IsolatedSettlementInbox):
    def __init__(self,x):
        super().__init__(x.g,cash_gate=x.rt._cash_gate);self.x=x
        self.receipt_call=ContextVar("fixture_typed_receipt_exact_attempt",default=None)
    @contextmanager
    def call(self,identity,symbol,attempt):
        if self.receipt_call.get() is not None:raise SettlementConflict("FIXTURE_TYPED_RECEIPT_NESTED_CONTEXT")
        token=self.receipt_call.set((identity,symbol,attempt))
        try:yield
        finally:self.receipt_call.reset(token)
    def _locked_scope(self,conn,physical,epoch):
        custody=super()._locked_scope(conn,physical,epoch)
        context=self.receipt_call.get()
        if context is None:raise SettlementConflict("FIXTURE_TYPED_RECEIPT_CONTEXT_UNPROVEN")
        identity,symbol,attempt=context
        if (identity.market!=physical["market"] or identity.account_id!=physical["account"]
                or symbol!=physical["symbol"] or identity.trading_epoch_id!=epoch):
            raise SettlementConflict("FIXTURE_TYPED_RECEIPT_CONTEXT_UNPROVEN")
        self.typed(conn,identity,physical,attempt)
        return custody
    def bind_ack(self,**kw):raise SettlementConflict("FIXTURE_TYPED_ORIGINAL_ACK_REQUIRED")
    def recover_kr_historical_ack(self,**kw):raise SettlementConflict("FIXTURE_TYPED_HISTORICAL_ACK_NOT_ENABLED")
    def bind_kr_original_ack(self,**kw):
        with self.call(kw["identity"],kw["symbol"],kw["attempt_id"]):return super().bind_kr_original_ack(**kw)
    def receive(self,**kw):
        with self.call(kw["identity"],kw["symbol"],kw["attempt_id"]):return super().receive(**kw)
    def typed(self,c,identity,physical,attempt):
        try:return self.x.link(c,identity,physical["symbol"],attempt,require_journal=True)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError) as exc:
            raise SettlementConflict("FIXTURE_TYPED_NATIVE_RECEIPT_LINK_UNPROVEN") from exc
    def _reservation(self,conn,identity,physical,attempt):
        r=super()._reservation(conn,identity,physical,attempt);self.typed(conn,identity,physical,attempt);return r
    def _exact_terminal_kr_pb1_replay(self,identity,physical,attempt_id,obs,body,digest):
        # Candidate uses original locked receipt path even for same-digest.
        # Do not promote the legacy read-only fast path to a NEW proof kind.
        with self.engine.connect() as c:self.typed(c,identity,physical,attempt_id)
        return False
    def drain(self,digest,**kw):
        with self.engine.connect() as c:
            row=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest)).mappings().one()
            _,identity,_,attempt,physical=_decode_sell_receipt(row,digest)
            self.typed(c,identity,physical,attempt)
        with self.call(identity,physical["symbol"],attempt):
            if row["state"]!="PENDING":
                # Historical APPLIED replay: exact typed link under original
                # writer/custody/reservation locks; no quote/custody size gate.
                from trader.compact_core_v4.recovery_budget import receipt_lock_config
                prepare=receipt_lock_config(kw.get("lock_timeout_ms"))
                with self.engine.begin() as c:
                    if prepare is not None:prepare(c)
                    self._locked_scope(c,physical,identity.trading_epoch_id)
                    b,i,o,a,ph=_decode_sell_receipt(row,digest)
                    self._check_observation(c,identity,physical,attempt,o,native_proof=row["native_kr_book_proof"],body=b)
                    actual=c.execute(sa.select(self.g.receipts).where(self.g.receipts.c.digest==digest).with_for_update()).mappings().one()
                    if dict(actual)!=dict(row) or actual["state"]=="PENDING":
                        raise SettlementConflict("FIXTURE_TYPED_HISTORICAL_RECEIPT_CHANGED")
                    return actual["state"]
            # Original settle_atomic may replay existing economics without
            # apply() or _reservation(); its finalizer still invokes our
            # exact selected-attempt _locked_scope under the same txn.
            return super().drain(digest,**kw)


class TypedFixtureReceipt(IsolatedKRReceiptRuntime):
    def __init__(self,x):
        self.x=x;rt=x.rt
        super().__init__(scope=x.scope,gateway=x.g,cash_gate=rt._cash_gate,decision_inbox=rt._inbox,
            sell_outcomes=rt._sell.outcomes,buy_outcomes=rt._buy.outcomes)
        self.sell=TypedFixtureSettlement(x)
    def drain_sell(self,digest,*,lock_timeout_ms=None):
        result=super().drain_sell(digest,lock_timeout_ms=lock_timeout_ms)
        if result=="APPLIED":return self.sell.drain(digest,lock_timeout_ms=lock_timeout_ms)
        return result
    def _validate_sell_link(self,row,*,identity,symbol,attempt_id,client_key,infinite):
        try:
            need(not infinite and row is not None)
            with self.x.g.engine.connect() as c:p,item,r,j=self.x.link(c,identity,symbol,attempt_id,require_journal=True)
            need(row["native_kr_proof"]==p and row["native_kr_proof_digest"]==kr_proof_digest(p)
                and row["kr_native_intent"]==j["kr_native_intent"] and row["token_digest"]==j["token_digest"]
                and row["identity"]==p["event_id"] and row["digest"]==p["event_digest"] and row["qty"]==p["qty"]
                and client_key==p["client_key"])
            return row
        except (ValueError,TypeError,AttributeError,KeyError,ArithmeticError,sa.exc.SQLAlchemyError) as exc:
            raise SettlementConflict("FIXTURE_SELECTED_NATIVE_RECEIPT_REQUIRES_EXACT_NEW_KIND") from exc
