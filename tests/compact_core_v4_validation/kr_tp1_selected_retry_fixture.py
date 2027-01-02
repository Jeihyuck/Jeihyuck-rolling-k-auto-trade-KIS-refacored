"""Dedicated isolated same-day KR TP1 ordinal2 full-fill validation.
Not a production runtime, no generic retry or authentic source/order grant.
The first immutable target stays 5; only its exact cancelled residual 3 can
reach the native fake route. A second partial/cancel is deliberately held.
"""
from contextlib import ExitStack,contextmanager
from contextvars import ContextVar
from dataclasses import dataclass,fields
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
from unittest.mock import patch
import json
import sqlalchemy as sa
import trader.compact_core_v4.kr_tp_stage_ledger as native_stage
from trader.compact_core_v4.kr_tp_stage_ledger import KRStageGuard
from trader.compact_core_v4.kr_pb1_native_proposal import KRProtectionProof,propose_pb1_protection,kr_proof_digest
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_payload import decode,encode,event_identity
from trader.compact_core_v4.kr_ack_evidence import KRSubmitIntent
from trader.compact_core_v4.native_quote_generation_fence import NativeQuoteGenerationFence
from trader.compact_core_v4.balance_custody_evidence import account_balance_current,account_source_digest
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.compact_core_v4.recovery_sources import OriginalBalance,CustodyRow,balance_rows_digest
from trader.compact_core_v4.reservation_gateway import ReservationResult
from trader.compact_core_v4.decision_reservation_handoff import HandoffResult
from trader.compact_core_v4.settlement_inbox import _decode_sell_receipt
from trader.execution_state import SemanticActionIdentity
from trader.settlement.core import SettlementConflict,preview_decision
from kr_tp1_selective_fake_execution_fixture import need,ClosedPriorRootsReadOnly,TypedFixturePreIO,TypedFixtureSettlement,SAFETY,FixtureFinalFence
from kr_tp1_selected_cancel_fixture import KRFixtureCancellationAudit,ATTEMPT,CLIENT,PARENT,CHILD,one,StageDiagnostic
from kr_tp1_typed_downstream_fixture import KRDownstreamFixture,SelectedDownstreamReceipt,StageSpec
from tp1_common_orderless_continuation import (dump,digest,hash_text,StageTargetRoot,StageAttemptTerminalAudit,
    StageActionAudit,ContinuationCustodyAudit,audit_continuation)

KIND="KR_PB1_NATIVE_SELECTIVE_TP1_REMAINDER_FIXTURE_V1"
BIND="KR_TYPED_TP1_REMAINDER_BOUND_FIXTURE_V1"
PREDECESSOR="KR_TYPED_TP1_RETRY_PREDECESSOR_FIXTURE_V1"
CUTOFF="KR_TYPED_TP1_RETRY_CURRENT_BOOK_FIXTURE_V1"
SPEC=StageSpec("TP1_REMAINDER","fixture-kr-tp1-ordinal2","fixture-kr-tp1-ordinal2-client","0000000788","native-tp1-remainder-2")

@dataclass(frozen=True)
class RetryCutoffSource:
    event_id:str
    event_digest:str
    started_at:datetime
    observed_at:datetime
    prior_terminal_chain:str
    prior_cancel_sha:str
    query_id:str
    raw_pages_json:str
    raw_pages_digest:str

    def payload(self):
        return dict(kind=CUTOFF,fixture_only=True,actual_source_authenticated=False,event_id=self.event_id,
            event_digest=self.event_digest,started_at=self.started_at.isoformat(),observed_at=self.observed_at.isoformat(),prior_terminal_chain=self.prior_terminal_chain,
            prior_cancel_sha=self.prior_cancel_sha,query_id=self.query_id,raw_pages_json=self.raw_pages_json,raw_pages_digest=self.raw_pages_digest)

    @property
    def sha256(self):return digest(self.payload())

    def valid(self,root,leg,item):
        try:
            previous=leg.cancel
            need(type(root) is StageTargetRoot and root.valid() and type(leg) is StageAttemptTerminalAudit
                and leg.valid(root) and leg.ordinal==1 and leg.state=="CANCELLED_PARTIAL_FILL"
                and previous is not None and previous.valid() and self.prior_cancel_sha==previous.sha256
                and self.prior_terminal_chain==leg.terminal_chain_digest(root)
                and self.event_id==event_identity(item) and self.event_digest==encode(item)[1] and item.lane is Lane.PB1_PROTECTION
                and item.event.scope.market=="KR" and sha256(item.event.scope.account.encode()).hexdigest()==root.identity.account_id
                and item.event.scope.epoch==root.identity.trading_epoch_id and item.event.scope.trading_date==root.identity.trade_date
                and item.event.symbol==root.symbol and item.event.observed_at==self.observed_at
                and previous.observed_at<self.started_at<=self.observed_at and self.observed_at-self.started_at<=timedelta(seconds=10)
                and type(self.query_id) is str and self.query_id=="fixture-native-retry-current-complete"
                and self.query_id!=previous.query_id and type(self.raw_pages_json) is str and len(self.raw_pages_json)<=262144
                and hash_text(self.raw_pages_json)==self.raw_pages_digest)
            old=json.loads(previous.raw_pages_json);new=json.loads(self.raw_pages_json)
            need(dump(old)==previous.raw_pages_json and dump(new)==self.raw_pages_json and new==old|{"query_id":self.query_id}
                and len(new["pages"])==1 and new["pages"][0]["continuation"]=="END")
            # Only an independently supplied complete unchanged native-shaped
            # fake book. No empty/missing row inference or late fill bypass.
            return True
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    @property
    def rows(self):return json.loads(self.raw_pages_json)["pages"][0]["rows"]


def make_cutoff_fixture(root,leg,item,*,raw_response,started,observed):
    # Actual separate fake source return captured at this decision. Manager
    # never synthesizes its payload from retained old cancel source.
    need(type(raw_response) is bytes and 0<len(raw_response)<=262144)
    raw=raw_response.decode("utf-8");body=json.loads(raw)
    need(dump(body)==raw and isinstance(body,dict))
    return RetryCutoffSource(event_identity(item),encode(item)[1],started,observed,leg.terminal_chain_digest(root),
        leg.cancel.sha256,body["query_id"],raw,hash_text(raw))


@dataclass(frozen=True,kw_only=True)
class KRRetryProof(KRProtectionProof):
    ordinal:int
    root_target_qty:int
    root_target_digest:str
    candidate_contract_sha:str
    original_buy_enrollment:str
    original_buy_receipt:str
    first_event_id:str
    first_event_digest:str
    prior_attempt:str
    prior_client:str
    prior_fill:int
    prior_cancel_sha:str
    prior_terminal_chain:str
    cutoff_sha:str
    cutoff_json:str
    native_tick_id:str
    legacy_proposal_json:str
    legacy_proposal_digest:str
    attempt_id:str
    client_key:str
    custody_snapshot_id:str
    custody_revision:int
    writer_term:int

    def payload(self):
        return super().payload()|dict(kind=KIND,fixture_only=True,real_order_authorized=False,ordinal=self.ordinal,
            root_target_qty=self.root_target_qty,root_target_digest=self.root_target_digest,candidate_contract_sha=self.candidate_contract_sha,
            original_buy_enrollment=self.original_buy_enrollment,original_buy_receipt=self.original_buy_receipt,
            first_event_id=self.first_event_id,first_event_digest=self.first_event_digest,prior_attempt=self.prior_attempt,
            prior_client=self.prior_client,prior_fill=self.prior_fill,prior_cancel_sha=self.prior_cancel_sha,
            prior_terminal_chain=self.prior_terminal_chain,cutoff_sha=self.cutoff_sha,cutoff=json.loads(self.cutoff_json),
            native_tick_id=self.native_tick_id,legacy_proposal=json.loads(self.legacy_proposal_json),legacy_proposal_digest=self.legacy_proposal_digest,
            attempt_id=self.attempt_id,client_key=self.client_key,custody_snapshot_id=self.custody_snapshot_id,
            custody_revision=self.custody_revision,writer_term=self.writer_term)


@dataclass(frozen=True)
class SelectedRetryGuard(KRStageGuard):
    """Explicit private retry guard type; native default remains V2-only."""


class KRRetryHistoricalAudit(KRFixtureCancellationAudit):
    """Existing exact prior native terminal proof, special aggregate retry
    context only after new own PKs/state are independently verified.
    """
    def __init__(self,e):
        super().__init__(e);self._retry_prior=ContextVar("kr_retry_verified_prior_parts",default=None)

    @contextmanager
    def exact_retry_prior(self,c,link,extra):
        need(c.in_transaction() and c.engine is self.g.engine and self._retry_prior.get() is None)
        token=self._retry_prior.set((c,link,tuple(extra)))
        try:yield
        finally:self._retry_prior.reset(token)

    def _first_link(self,c,cap,*,cancelled):
        x=self._retry_prior.get()
        if x is None:return super()._first_link(c,cap,cancelled=cancelled)
        need(cancelled is True and x[0] is c)
        return x[1]

    def prior_complete(self,c,b,buy,own):
        x=self._retry_prior.get()
        if x is not None:
            need(x[0] is c);own=list(own)+list(x[2])
        super().prior_complete(c,b,buy,own)


@dataclass(frozen=True)
class RetryDiagnostic:
    status:str
    confirmed:int|None=None
    remaining:int|None=None
    stage:str|None=None
    order_authorized:bool=False
    stage_authorized:bool=False

class SelectedRetrySettlement(TypedFixtureSettlement):
    """Only exact selected original KR ordinal2 aggregate base; no caller
    quantity flag, no generic receipt authorization or returned-state spoof.
    """
    def _kr_pb1_attempt_filled_base(self,c,*,identity,physical,attempt,observation,decision,reservation,custody):
        return self._verified_retry_base(c,identity=identity,physical=physical,attempt=attempt,observation=observation,
            decision=decision,reservation=reservation,custody=custody,expected_manager=KRSelectedRetryFixture,expected_cumulative=3)

    def _verified_retry_base(self,c,*,identity,physical,attempt,observation,decision,reservation,custody,expected_manager,expected_cumulative):
        x=self.x
        try:
            ctx=x.atomic_apply.get()
            need(type(x) is expected_manager and c.engine is x.g.engine and c.in_transaction()
                and identity==x.identity and physical==x.physical and attempt==SPEC.attempt
                and self.receipt_call.get()==(identity,x.symbol,attempt)
                and ctx is not None and ctx[0] is c and ctx[1]==SPEC and ctx[3]==observation
                and ctx[4]==decision==preview_decision(observation))
            rr=one(c,x.g.receipts,digest=ctx[2])
            need(rr is not None and rr["attempt_id"]==SPEC.attempt and rr["state"]=="PENDING")
            root,leg,live,h=x.chain(c,current=False)
            need(root.target_qty==5 and leg.filled_qty==2 and live["a"]["filled_qty_before_attempt"]==leg.filled_qty
                and live["a"]["cumulative_filled_qty"]==leg.filled_qty and live["a"]["remaining_target_qty"]==3
                and live["t"]["attempt_state"]=="ACKED" and live["r"]==reservation and h==custody
                and live["r"]["filled"]==0 and live["r"]["terminal"] is False and live["obs"]==observation
                and observation.requested_qty==3 and observation.cumulative_qty==decision.qty_delta==expected_cumulative)
            return leg.filled_qty
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError) as exc:
            raise SettlementConflict("FIXTURE_SELECTED_RETRY_BASE_UNPROVEN") from exc


class SelectedRetryReceipt(SelectedDownstreamReceipt):
    def __init__(self,x):
        super().__init__(x);self.sell=SelectedRetrySettlement(x)

    def drain_sell(self,receipt_digest,*,lock_timeout_ms=None):
        # Keep exact native atomic application/evidence insertion witness
        # from the green downstream fixture. A selected PENDING replay never
        # silently finalizes an existing application/evidence split.
        x=self.x
        with x.g.engine.connect() as c:
            rr=one(c,x.g.receipts,digest=receipt_digest)
            need(rr is not None)
            _,identity,expected,attempt,physical=_decode_sell_receipt(rr,receipt_digest)
            need(identity==x.identity and attempt==x.spec.attempt and physical==x.physical)
        import trader.compact_core_v4.settlement_inbox as ns
        original=ns.settle_atomic
        def guarded(engine,observation,apply,**kw):
            need(engine is x.g.engine and observation==expected)
            final=kw["finalize_receipt"]
            def finalize(c,actual,replayed):
                need(c.engine is x.g.engine and c.in_transaction() and actual==expected)
                if replayed:
                    # Native duplicate-evidence replay skips apply. Acquire
                    # original writer/custody after native application lock,
                    # validate exact historical lineage, and refuse promotion.
                    x.chain(c,current=False)
                    live=one(c,x.g.receipts,digest=receipt_digest)
                    need(live is not None and live["state"]=="PENDING" and live["attempt_id"]==x.spec.attempt)
                    raise SettlementConflict("FIXTURE_SELECTED_RETRY_PENDING_REPLAY_UNPROVEN")
                return final(c,actual,replayed)
            return original(engine,observation,apply,**(kw|{"finalize_receipt":finalize}))
        with patch.object(ns,"settle_atomic",side_effect=guarded):
            return super().drain_sell(receipt_digest,lock_timeout_ms=lock_timeout_ms)

class KRSelectedRetryFixture:
    # Reuse the previously independently green exact native ACK/economic
    # full-only predicate and atomic settlement insertion witness. This is
    # a different explicit root/attempt validator, not V2 stage authority.
    proof_type=KRRetryProof
    guard_type=SelectedRetryGuard
    spec=SPEC
    requested_qty=3
    ordinal=2
    aggregate_base=2
    proof_kind=KIND
    binding_kind=BIND
    raw_ack=KRDownstreamFixture.raw_ack
    own_economics=KRDownstreamFixture.own_economics
    _own_economics_exact=KRDownstreamFixture._own_economics_exact

    def __init__(self,e,cap,cancel,native_balance):
        self.e=e;self.fx=e.fx;self.g=e.g;self.rt=e.rt;self.scope=e.scope;self.identity=e.identity;self.symbol=e.symbol
        self.cap=cap;self.cancel=cancel;self.balance=native_balance;self.cutoff=None
        self.account=dict(market="KR",account=e.identity.account_id);self.physical=self.account|{"symbol":self.symbol}
        self.prior=KRRetryHistoricalAudit(e)
        self.meta=sa.MetaData()
        self.bindings=sa.Table("cc_v4_fixture_kr_tp1_ordinal2_binding",self.meta,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("body",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False))
        self.meta.create_all(self.g.engine)
        self.explicit=ContextVar("selected_kr_tp1_retry_explicit",default=None)
        self.legacy=ContextVar("selected_kr_tp1_retry_original_safety",default=None)
        self.atomic_apply=ContextVar("selected_kr_tp1_retry_atomic_apply",default=None)
        self.closed={};self.acks={};self.books={};self._installed=False
        self.preio=TypedFixturePreIO(self);self.receipts=SelectedRetryReceipt(self)
        # SelectedDownstreamReceipt uses x.manager (all shared exact callback
        # inputs) but this isolated retry has only one known ordinal.
        self.manager=self

    def locked(self,c):
        need(c.engine is self.g.engine)
        g=self.g;w=g._locked(c,g.writer,self.account,"term");h=g._locked(c,g.custody,self.physical,"holding")
        b=one(c,g.binding,**self.physical)
        need(c.in_transaction() and w is not None and h is not None and w["epoch"]==self.scope.epoch and w["term"]==1
            and b is not None and b["epoch"]==self.scope.epoch and b["owner"]=="PB1" and b["lifecycle"]==self.identity.lifecycle_id)
        return h

    def original_prior(self,c):
        result=self.prior.verify_cancelled(c,self.cap,self.cancel)
        root=result[-1];leg=self.prior.stage_leg(self.cap,result,self.cancel)
        self.exact_first(root,leg);self.typed_inventory(c,root)
        return root,leg

    def typed_inventory(self,c,root):
        # No unmatched sidecar target or BUY enrollment may hide outside
        # the exact native root inventory of this bounded scratch fixture.
        targets=c.execute(sa.select(self.e.registry.targets).limit(2)).mappings().all()
        enroll=c.execute(sa.select(self.fx.probe.table).limit(2)).mappings().all()
        rec=one(c,self.g.receipts,digest=root.original_buy_receipt)
        need(len(targets)==1 and targets[0]["body"]==root.target_body and targets[0]["digest"]==root.target_digest
            and len(enroll)==1 and rec is not None and rec["state"]=="APPLIED"
            and enroll[0]["attempt_id"]==rec["attempt_id"]==self.fx.original_buy.context.attempt_id
            and enroll[0]["market"]=="KR" and enroll[0]["account"]==self.identity.account_id
            and enroll[0]["owner"]=="PB1" and enroll[0]["cycle"]==self.identity.lifecycle_id)

    def exact_first(self,root,leg):
        need(root.valid() and leg.valid(root) and root.identity==self.identity and root.symbol==self.symbol
            and root.target_qty==root.initial_holding==5 and leg.ordinal==1 and leg.attempt_id==ATTEMPT
            and leg.client_key==CLIENT and leg.requested_qty==5 and leg.filled_qty==2
            and leg.cumulative_notional==Decimal(52) and leg.state=="CANCELLED_PARTIAL_FILL"
            and leg.cancel==self.cancel and leg.receipt_digest==self.cap.receipt
            and leg.terminal_observed_at==self.cancel.observed_at)

    def raw_balance_current(self,h,holding):
        try:
            b=self.balance;bp=h["account_source_proof"];now=self.fx.now
            need(type(b) is OriginalBalance and b.verified(market="KR",account_scope=self.identity.account_id,
                epoch=self.scope.epoch,trade_date=self.scope.trading_date,started=b.observed_at,ended=now)
                and b.rows==(CustodyRow(self.symbol,holding,holding),) and b.rows_sha256==balance_rows_digest(b.rows)
                and type(bp) is dict and str(h["snapshot_id"]).startswith("account-balance-")
                and bp["observed"]==b.observed_at.isoformat() and bp["rows_sha256"]==b.rows_sha256
                and bp["source_digest"]==account_source_digest(self.scope,1,bp["source_token"],bp["observed"],b.rows_sha256)
                and h["uncertain"] is False and h["uncertain_reason"] is None and h["holding"]==h["orderable"]==holding
                and self.cancel.observed_at<b.observed_at<=now<b.observed_at+timedelta(seconds=30)
                and h["revision"]>self.cancel.custody_revision+1 and h["snapshot_id"]!=self.cancel.custody_snapshot_id)
            return True
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def current(self,item,deadline,custody=None):
        try:
            need(type(self.cutoff) is RetryCutoffSource and self.cutoff.event_id==event_identity(item)
                and self.cutoff.event_digest==encode(item)[1] and self.cutoff.observed_at==item.event.observed_at
                and self.fx.ws_gate.is_event_current(self.fx.ws_owner,item.event)
                and self.e.current(item,deadline,custody))
            return custody is None or self.raw_balance_current(custody,3)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def current_inventory(self,c,h,holding):
        need(self.raw_balance_current(h,holding) and account_balance_current(h,self.scope,self.identity,1,
            lambda:self.fx.now,conn=c,gateway=self.g))

    def initial(self,c,claim=None):
        h=self.locked(c);root,leg=self.original_prior(c);self.current_inventory(c,h,3)
        need(not c.execute(sa.select(self.bindings).limit(1)).first())
        a=one(c,self.g.actions,action_key=self.identity.action_key);bp=h["account_source_proof"]
        act=StageActionAudit(a["action_key"],a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],
            a["filled_qty_before_attempt"],a["active_attempt_id"],a["action_state"],a["trade_date"])
        custody=ContinuationCustodyAudit("KR",self.identity.account_id,self.scope.epoch,self.identity.lifecycle_id,self.symbol,
            h["snapshot_id"],h["revision"],h["holding"],h["orderable"],self.balance.observed_at,self.fx.now,timedelta(seconds=30),
            False,False,True,0,bp["source_digest"])
        verified=audit_continuation(root=root,legs=(leg,),action=act,custody=custody,
            verify_root=lambda v:v==root,verify_attempt=lambda rr,ll:rr==root and ll==leg,
            verify_current=lambda rr,ls,aa,hh:rr==root and ls==(leg,) and aa==act and hh==custody)
        need((verified.status,verified.confirmed_stage_fill,verified.remaining_target,verified.diagnostic_qty,
            verified.order_authorized,verified.stage_completed)==("REMAINDER_AUDIT_ONLY",2,3,3,False,False))
        if claim is not None:
            need(claim.scope==self.scope and claim.item.event.symbol==self.symbol and claim.item.event.observed_at>=self.balance.observed_at
                and type(self.cutoff) is RetryCutoffSource and self.cutoff.valid(root,leg,claim.item))
        return root,leg,h

    def predecessor(self,root,leg,item,snapshot,revision):
        need(type(self.cutoff) is RetryCutoffSource and self.cutoff.valid(root,leg,item)
            and type(revision) is int and revision>self.cancel.custody_revision+1 and type(snapshot) is str
            and snapshot!=self.cancel.custody_snapshot_id)
        return digest(dict(kind=PREDECESSOR,root_target=root.target_digest,root_candidate=root.candidate_sha,root_legacy=root.legacy_sha,
            terminal_chain=leg.terminal_chain_digest(root),cutoff_sha=self.cutoff.sha256,scope=dict(market="KR",
                account=root.identity.account_id,epoch=self.scope.epoch,date=self.scope.trading_date.isoformat(),cycle=self.identity.lifecycle_id,symbol=self.symbol),
            event_id=event_identity(item),event_digest=encode(item)[1],snapshot=snapshot,revision=revision,ordinal=2,remaining=3))

    def pure_legacy(self,item,root,leg,snapshot,revision,*,other=False):
        hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,self.symbol,3,3),),
            ledger_rows=(OwnershipWitness(self.scope,self.symbol,"PB1",self.identity.lifecycle_id,3),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        args=dict(holdings=hp,position=self.fx.position(3),contract=self.fx.base,stage_states={},native_tick_id=SPEC.tick,
            native_mark=float(item.quote.bid),native_price_field="bid",now=item.event.observed_at,max_quote_age=timedelta(seconds=5),
            verified_quote_owner=True,verified_native_policy=True,verified_stage_state=True,unresolved_sell=False,
            other_safety_exit=other,order_type="MARKET")
        initial=propose_pb1_protection(item,**args)
        if initial.status!="KR_NATIVE_EXACT_STAGE_LEDGER_REQUIRED":return initial
        return propose_pb1_protection(item,**args,stage_ledger_digest=self.predecessor(root,leg,item,snapshot,revision))

    def expected_proof(self,root,leg,item,snapshot,revision):
        legacy=self.pure_legacy(item,root,leg,snapshot,revision).proof
        need(type(legacy) is KRProtectionProof and legacy.identity==self.identity and legacy.reason=="KR_TAKE_PROFIT_TP1"
            and legacy.stage=="KR_US_TP1" and legacy.holding==legacy.orderable==3 and 0<legacy.qty<3
            and legacy.contract_sha==root.legacy_sha==self.fx.base["sha256"])
        args={f.name:getattr(legacy,f.name) for f in fields(KRProtectionProof)};args["qty"]=3
        return self.proof_type(**args,ordinal=2,root_target_qty=root.target_qty,root_target_digest=root.target_digest,
            candidate_contract_sha=root.candidate_sha,original_buy_enrollment=root.original_buy_enrollment,
            original_buy_receipt=root.original_buy_receipt,first_event_id=root.first_event_id,first_event_digest=root.first_event_digest,
            prior_attempt=leg.attempt_id,prior_client=leg.client_key,prior_fill=leg.filled_qty,prior_cancel_sha=leg.cancel.sha256,
            prior_terminal_chain=leg.terminal_chain_digest(root),cutoff_sha=self.cutoff.sha256,cutoff_json=dump(self.cutoff.payload()),
            native_tick_id=SPEC.tick,legacy_proposal_json=dump(legacy.payload()),legacy_proposal_digest=kr_proof_digest(legacy.payload()),
            attempt_id=SPEC.attempt,client_key=SPEC.client,custody_snapshot_id=snapshot,custody_revision=revision,writer_term=1)

    def binding_body(self,p):
        return dict(kind=self.binding_kind,fixture_only=True,real_order_authorized=False,ordinal=self.ordinal,attempt_id=self.spec.attempt,client_key=self.spec.client,
            action_key=self.identity.action_key,root_target=p["root_target_digest"],candidate=p["candidate_contract_sha"],
            legacy=p["contract_sha"],terminal_chain=p["prior_terminal_chain"],cutoff_sha=p["cutoff_sha"],
            native_proof_digest=kr_proof_digest(p),event_id=p["event_id"],event_digest=p["event_digest"],
            snapshot=p["custody_snapshot_id"],revision=p["custody_revision"],writer_term=p["writer_term"],qty=p["qty"])

    def prior_rows(self,spec):
        need(spec==self.spec and type(self.cutoff) is RetryCutoffSource)
        return self.cutoff.rows

    def prior_static_link(self,c):
        g=self.g;e=self.e;i=self.identity
        p,item=e._static_first_link(c,i,self.symbol,ATTEMPT)
        r=one(c,g.reservations,attempt_id=ATTEMPT);t=one(c,g.attempts,attempt_id=ATTEMPT);j=one(c,g.dispatch_journal,attempt_id=ATTEMPT)
        need(r is not None and t is not None and j is not None
            and all(r[k]==v for k,v in self.physical.items())
            and r["action_key"]==t["action_key"]==j["action_key"]==i.action_key
            and r["client_key"]==t["client_order_key"]==p["client_key"]==CLIENT
            and r["requested"]==t["requested_qty"]==p["qty"]==5 and r["filled"]==t["cumulative_filled_qty"]==2
            and r["terminal"] is True and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1"
            and t["attempt_no"]==1 and t["attempt_state"]=="CANCELLED_PARTIAL_FILL" and t["authoritative"] is True
            and j["status"] in ("POSSIBLE_SEND","FAKE_ACK_OBSERVED","FAKE_ACK_LOST")
            and j["writer_term"]==r["writer_term"]==p["writer_term"]==1 and j["snapshot_id"]==p["custody_snapshot_id"]
            and type(j["kr_native_intent"]) is dict)
        intent=j["kr_native_intent"];submitted=datetime.fromisoformat(intent["submitted_at"])
        need(KRSubmitIntent(p["portfolio_epoch"],p["order_type"],submitted).freeze(identity=i,symbol=self.symbol,
            attempt_id=ATTEMPT,client_key=CLIENT,requested_qty=5)==intent
            and item.event.observed_at<=submitted<=datetime.fromisoformat(p["quote_deadline"]))
        return p,item,r,j

    def root_action(self,c):
        g=self.g;i=self.identity;a=one(c,g.actions,action_key=i.action_key)
        need(a is not None and a["env"]=="practice" and a["market"]=="KR" and a["account_id"]==i.account_id
            and a["trading_epoch_id"]==self.scope.epoch and a["trade_date"]==self.scope.trading_date
            and a["strategy_owner"]=="PB1" and a["lifecycle_id"]==i.lifecycle_id
            and a["action"]==i.action and a["action_instance"] is None and a["target_qty"]==5
            and a["filled_qty_before_attempt"]==2
            and c.execute(sa.select(g.attempts.c.attempt_id).where(g.attempts.c.action_key==i.action_key)
                .order_by(g.attempts.c.attempt_no)).scalars().all()==[ATTEMPT,SPEC.attempt])
        return a

    def active_matrix(self,c,r,t):
        a=self.root_action(c);spec=self.spec;base=self.aggregate_base;requested=self.requested_qty
        state=t["attempt_state"];n=r["filled"];active=r["terminal"] is False and a["active_attempt_id"]==spec.attempt
        if state=="CREATED":
            need(active and n==0 and t["cumulative_filled_qty"] is None and t["authoritative"] is False
                and a["action_state"]=="IN_FLIGHT" and a["cumulative_filled_qty"] is None and a["remaining_target_qty"] is None
                and r["native_economics_mode"] is None)
        elif state=="UNRESOLVED":
            need(active and n==0 and t["cumulative_filled_qty"] is None and t["authoritative"] is False
                and a["action_state"]=="UNCERTAIN" and a["cumulative_filled_qty"] is None and a["remaining_target_qty"] is None
                and r["native_economics_mode"] is None)
        elif state=="ACKED":
            need(active and n==0 and t["cumulative_filled_qty"]==0 and t["authoritative"] is True
                and a["action_state"]=="IN_FLIGHT" and a["cumulative_filled_qty"]==base and a["remaining_target_qty"]==requested
                and r["native_economics_mode"] in (None,"KR_EXACT_CUMULATIVE_V1"))
        elif state=="FILLED":
            need(r["terminal"] is True and n==requested and t["cumulative_filled_qty"]==requested and t["authoritative"] is True
                and a["action_state"]=="SATISFIED" and a["cumulative_filled_qty"]==base+requested and a["remaining_target_qty"]==0
                and a["active_attempt_id"] is None and r["native_economics_mode"]=="KR_EXACT_CUMULATIVE_V1")
        else:
            # No new partial/cancel recovery is implemented in this isolated
            # full-only ordinal2 bridge. Fail closed, never stage advancement.
            raise ValueError("fixture ordinal2 state unsupported")
        return a

    def second_cancel_extra(self,c,p,item,r,t,j,obs):
        need(one(c,self.g.cancel_proofs,attempt_id=self.spec.attempt) is None)
        return []

    def local_retry(self,c,*,terminal=False):
        g=self.g;i=self.identity;rt=self.rt;spec=self.spec;requested=self.requested_qty
        side=one(c,self.bindings,attempt_id=spec.attempt);out=one(c,rt._sell.outcomes,attempt_id=spec.attempt)
        need(side is not None and out is not None and c.execute(sa.select(self.bindings.c.attempt_id).limit(2)).scalars().all()==[spec.attempt])
        p=out["native_kr_proof"];body=self.binding_body(p)
        need(type(p) is dict and p["kind"]==self.proof_kind and p["ordinal"]==self.ordinal and p["attempt_id"]==spec.attempt and p["client_key"]==spec.client
            and p["action_key"]==out["action_key"]==i.action_key and p["symbol"]==self.symbol
            and p["cycle"]==i.lifecycle_id and p["holding"]==p["orderable"]==p["qty"]==out["qty"]==requested
            and p["writer_term"]==1 and p["event_id"]==out["identity"] and p["event_digest"]==out["digest"]
            and p["quote_deadline"]==out["native_quote_deadline"] and out["client_key"]==spec.client
            and kr_proof_digest(p)==out["native_kr_proof_digest"] and side["body"]==dump(body) and side["digest"]==digest(body)
            and out["native_quote_deadline_digest"]==NativeQuoteGenerationFence.deadline_digest(p["event_id"],p["event_digest"],
                i.action_key,spec.attempt,p["quote_deadline"]))
        ev=one(c,rt._inbox.events,identity=p["event_id"])
        need(ev is not None and ev["state"]=="DONE" and ev["digest"]==p["event_digest"] and ev["symbol"]==self.symbol)
        item=decode(ev["payload"],ev["digest"])
        need(event_identity(item)==p["event_id"] and encode(item)[1]==p["event_digest"] and item.event.scope==self.scope
            and item.lane is Lane.PB1_PROTECTION and item.event.symbol==self.symbol)
        r=one(c,g.reservations,attempt_id=spec.attempt);t=one(c,g.attempts,attempt_id=spec.attempt)
        need(r is not None and t is not None and all(r[k]==v for k,v in self.physical.items())
            and r["action_key"]==t["action_key"]==i.action_key and r["client_key"]==t["client_order_key"]==spec.client
            and r["requested"]==t["requested_qty"]==requested and r["writer_term"]==1 and t["attempt_no"]==self.ordinal)
        a=self.active_matrix(c,r,t)
        j=one(c,g.dispatch_journal,attempt_id=spec.attempt)
        if t["attempt_state"]=="CREATED":need(j is None)
        else:
            need(j is not None and j["action_key"]==i.action_key and j["writer_term"]==1
                and j["snapshot_id"]==p["custody_snapshot_id"] and j["status"] in ("POSSIBLE_SEND","FAKE_ACK_OBSERVED","FAKE_ACK_LOST")
                and type(j["kr_native_intent"]) is dict)
            intent=j["kr_native_intent"];submitted=datetime.fromisoformat(intent["submitted_at"])
            need(KRSubmitIntent(p["portfolio_epoch"],p["order_type"],submitted).freeze(identity=i,symbol=self.symbol,
                attempt_id=spec.attempt,client_key=spec.client,requested_qty=requested)==intent
                and item.event.observed_at<=submitted<=datetime.fromisoformat(p["quote_deadline"]))
        own=[(g.attempts,"attempt_id",spec.attempt),(g.reservations,"attempt_id",spec.attempt),(rt._sell.outcomes,"attempt_id",spec.attempt)]
        if j is not None:own.append((g.dispatch_journal,"attempt_id",spec.attempt))
        # Reuse original exact ACK/book/receipt/application/evidence predicate,
        # including same-connection fresh native INSERT 1+1 callback witness.
        more,obs=self.own_economics(c,spec,i,p,r,j,require_terminal=terminal)
        more+=self.second_cancel_extra(c,p,item,r,t,j,obs)
        if terminal:
            cap=self.closed[spec.stage]
            need(cap.snapshot==p["custody_snapshot_id"] and cap.revision==p["custody_revision"]+1)
        return dict(p=p,projected=p|{"_native_payload":p},item=item,r=r,t=t,a=a,j=j,own=own+more,obs=obs)

    def additional_verified_own(self,c,live):return []

    def chain(self,c,*,current=False):
        h=self.locked(c)
        terminal=SPEC.stage in self.closed
        live=self.local_retry(c,terminal=terminal)
        # Verify old native first attempt, then re-run actual old raw
        # cancellation/ACK/receipt/application closure with only individually
        # verified new own PKs excluded (shared action excluded once by old root).
        first_link=self.prior_static_link(c)
        with self.prior.exact_retry_prior(c,first_link,live["own"]+self.additional_verified_own(c,live)):
            result=self.prior.verify_cancelled(c,self.cap,self.cancel)
        root=result[-1];leg=self.prior.stage_leg(self.cap,result,self.cancel);self.exact_first(root,leg);self.typed_inventory(c,root)
        p=live["p"];item=live["item"]
        expected=self.expected_proof(root,leg,item,p["custody_snapshot_id"],p["custody_revision"])
        need(expected.payload()==p)
        if current:
            self.current_inventory(c,h,3)
            need(live["t"]["attempt_state"] in ("CREATED","UNRESOLVED") and not live["r"]["terminal"] and live["r"]["filled"]==0
                and live["obs"] is None and one(c,self.g.ack_bindings,attempt_id=SPEC.attempt) is None
                and h["snapshot_id"]==p["custody_snapshot_id"] and h["revision"]==p["custody_revision"]
                and self.current(item,datetime.fromisoformat(p["quote_deadline"]),h))
        return root,leg,live,h

    def link(self,c,identity,symbol,attempt,*,require_journal):
        need(identity==self.identity and symbol==self.symbol and attempt==self.spec.attempt)
        root,leg,live,h=self.chain(c,current=False)
        need(not require_journal or live["j"] is not None)
        return live["projected"],live["item"],live["r"],live["j"]

    def complete_preio_roots(self,c,p,r,j):
        need(self._installed and self.spec.stage not in self.closed)
        _,_,live,_=self.chain(c,current=True)
        need(live["projected"]==p and live["r"]==r and live["j"]==j)

    def read_terminal(self):
        try:
            with self.g.engine.begin() as c:
                root,leg,live,h=self.chain(c,current=False)
                self.current_inventory(c,h,0)
                cap=self.closed[SPEC.stage]
                need(live["t"]["attempt_state"]=="FILLED" and live["a"]["action_state"]=="SATISFIED"
                    and live["obs"] is not None and live["obs"].cumulative_qty==3
                    and leg.filled_qty+live["obs"].cumulative_qty==root.target_qty==5
                    and h["revision"]>cap.revision and h["snapshot_id"]!=cap.snapshot and self.balance.observed_at>cap.observed)
                return RetryDiagnostic("TARGET_ECONOMICS_REACHED_AUDIT_ONLY",5,0,"FULL_CLOSED_NO_DOWNSTREAM")
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError,SettlementConflict):
            return RetryDiagnostic("FIXTURE_RETRY_TERMINAL_UNPROVEN")

    def capture_cutoff(self,claim,*,read_book):
        need(self.cutoff is None and claim.scope==self.scope and claim.item.event.symbol==self.symbol and callable(read_book))
        with self.g.engine.begin() as c:root,leg,h=self.initial(c)
        started=self.fx.now
        raw=read_book(scope=self.scope,symbol=self.symbol,all_exchanges=True)
        observed=self.fx.now
        candidate=make_cutoff_fixture(root,leg,claim.item,raw_response=raw,started=started,observed=observed)
        need(candidate.valid(root,leg,claim.item))
        self.cutoff=candidate
        return candidate

    def allow_selected_cancel(self,recovery,kw):return False

    def denial_selected(self,i,s):return self.e.selected(i,s)

    @contextmanager
    def installed(self):
        need(not self._installed);self._installed=True
        g=self.g;rt=self.rt;e=self.e;spec=self.spec;requested=self.requested_qty
        old_runtime=rt.reserve_pb1_protection;old_handoff=rt._sell.reserve_then_complete
        old_gateway=g.reserve_sell;old_acquire=g.claims.acquire;old_validator=native_stage.validate_stage_guard;old_arm=rt._sell_fence.arm
        from trader.execution_claims import ExecutionClaim
        from trader.compact_core_v4.cancel_recovery import IsolatedCancelRecovery
        def selected(i,s):return self.denial_selected(i,s)
        def runtime(claim,**kw):
            if claim.scope!=self.scope or claim.item.event.symbol!=self.symbol:return old_runtime(claim,**kw)
            token=self.legacy.set(claim)
            try:return old_runtime(claim,**kw)
            finally:self.legacy.reset(token)
        def handoff(claim,**kw):
            i=kw["identity"];p=kw.get("_kr_native_proof")
            if not selected(i,claim.item.event.symbol):return old_handoff(claim,**kw)
            ctx=self.explicit.get()
            if (ctx is not None and claim==ctx["claim"] and p is ctx["proof"]
                    and kw.get("_kr_stage_guard") is ctx["guard"] and i==self.identity
                    and kw["attempt_id"]==spec.attempt and kw["client_order_key"]==spec.client and kw["qty"]==requested):
                return old_handoff(claim,**kw)
            if (self.legacy.get()==claim and type(p) is KRProtectionProof and p.reason in SAFETY
                    and p.identity==i and p.event_id==claim.identity and p.event_digest==encode(claim.item)[1]):
                token=e.safety_call.set(p)
                try:return old_handoff(claim,**kw)
                finally:e.safety_call.reset(token)
            return HandoffResult(f"FIXTURE_SELECTED_ORDINAL{self.ordinal}_ONLY",kw["attempt_id"])
        def validator(c,gw,guard,*,scope,identity,symbol):
            if not selected(identity,symbol):return old_validator(c,gw,guard,scope=scope,identity=identity,symbol=symbol)
            ctx=self.explicit.get()
            try:
                need(ctx is not None and gw is g and c.engine is g.engine and c.in_transaction()
                    and type(guard) is self.guard_type and guard is ctx["guard"] and identity==self.identity
                    and scope==self.scope and symbol==self.symbol and guard.scope==scope and guard.symbol==symbol
                    and guard.cycle==identity.lifecycle_id and guard.native_lifecycle==self.fx.fixture_native_lifecycle
                    and guard.portfolio_epoch=="portfolio-A" and guard.contract_sha==self.fx.base["sha256"]
                    and guard.outcomes is rt._sell.outcomes and guard.events is rt._inbox.events
                    and guard.next_stage=="TP1" and guard.include_runner is True)
                root,leg,h=self.initial(c,ctx["claim"])
                p=self.expected_proof(root,leg,ctx["claim"].item,h["snapshot_id"],h["revision"])
                need(p==ctx["proof"] and guard.digest==p.stage_ledger_digest
                    and h["snapshot_id"]==ctx["snapshot"] and self.current(ctx["claim"].item,datetime.fromisoformat(p.quote_deadline),h))
                ctx["verified"]=(c,root,leg,h)
                return True
            except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError,SettlementConflict):
                return False
        def acquire(identity,**kw):
            if not selected(identity,self.symbol):return old_acquire(identity,**kw)
            safety=e.safety_call.get()
            if type(safety) is KRProtectionProof and safety.identity==identity and safety.reason in SAFETY:
                return old_acquire(identity,**kw)
            ctx=self.explicit.get()
            if (ctx is None or ctx.get("verified") is None or identity!=self.identity or kw.get("_conn") is not ctx["verified"][0]
                    or kw.get("attempt_id")!=spec.attempt or kw.get("client_order_key")!=spec.client or kw.get("requested_qty")!=requested
                    or kw.get("fresh_validation") is not False or kw.get("allow_partial_retry") is not False
                    or kw.get("retry_action_prefix") is not None):
                return ExecutionClaim(False,identity.action_key,reason=f"FIXTURE_SELECTED_ORDINAL{self.ordinal}_CLAIM_ONLY")
            # Exact original lower kernel; allow only the ENTIRE remainder.
            # No generic fresh flag, local no-send masquerade or partial retry.
            return old_acquire(identity,**(kw|{"fresh_validation":True}))
        def gateway(**kw):
            i=kw["identity"];s=kw["symbol"];attempt=kw["attempt_id"]
            if not selected(i,s):return old_gateway(**kw)
            safety=e.safety_call.get()
            if type(safety) is KRProtectionProof and safety.identity==i and safety.reason in SAFETY and safety.qty==kw["qty"]:
                return old_gateway(**kw)
            ctx=self.explicit.get()
            if (ctx is None or type(ctx["proof"]) is not self.proof_type or type(ctx["guard"]) is not self.guard_type
                    or i!=self.identity or kw.get("scope")!=self.scope or attempt!=spec.attempt or kw["client_order_key"]!=spec.client
                    or kw["qty"]!=requested or kw["writer_term"]!=1 or kw["custody_snapshot_id"]!=ctx["snapshot"]
                    or kw.get("_kr_stage_guard") is not ctx["guard"] or kw.get("_kr_expected_custody")!=(requested,requested)
                    or kw.get("_conn") is None or kw.get("_no_send_fresh_decision",False) is not False or any(kw.get(k) is not None for k in ("_prior_soft_fill","_prior_no_send",
                        "_kr_infinite_proof","_tqqq_exit_proof","_us_runner_proof","_balance_denial_rearm"))):
                return ReservationResult(f"FIXTURE_SELECTED_ORDINAL{self.ordinal}_ONLY",attempt)
            out=old_gateway(**kw)
            if out.status=="RESERVED_NOT_DISPATCH_AUTHORIZED":
                c,root,leg,h=ctx["verified"];need(c is kw["_conn"] and c.in_transaction())
                p=ctx["proof"].payload()
                r=one(c,g.reservations,attempt_id=spec.attempt);t=one(c,g.attempts,attempt_id=spec.attempt)
                need(r is not None and t is not None and t["attempt_state"]=="CREATED" and r["filled"]==0 and r["terminal"] is False)
                self.active_matrix(c,r,t)
                body=self.binding_body(p)
                c.execute(self.bindings.insert().values(attempt_id=spec.attempt,body=dump(body),digest=digest(body)))
                if ctx["fault"] is not None:ctx["fault"]()
                if not self.current(ctx["claim"].item,datetime.fromisoformat(p["quote_deadline"]),h):
                    raise FixtureFinalFence("fixture retry late source or quote")
            return out
        def arm(**kw):
            if selected(kw.get("identity"),kw.get("symbol")) and not e._legacy_safety_outcome(kw["identity"],kw["attempt_id"]):return None
            return old_arm(**kw)
        def lower(method):
            original=getattr(rt.receipts.sell,method)
            def guarded(*a,**kw):
                identity=kw.get("identity",a[0] if a and isinstance(a[0],SemanticActionIdentity) else None)
                if selected(identity,kw.get("symbol")) and not e._legacy_safety_outcome(identity,kw.get("attempt_id")):
                    raise SettlementConflict(f"FIXTURE_SELECTED_ORDINAL{self.ordinal}_RECEIPT_ONLY")
                return original(*a,**kw)
            return guarded
        old_drain=rt.receipts.sell.drain
        def drain(d,*a,**kw):
            with g.engine.connect() as c:rr=one(c,g.receipts,digest=d)
            if rr is not None:
                _,identity,_,attempt,physical=_decode_sell_receipt(rr,d)
                if selected(identity,physical["symbol"]) and not e._legacy_safety_outcome(identity,attempt):
                    raise SettlementConflict(f"FIXTURE_SELECTED_ORDINAL{self.ordinal}_RECEIPT_ONLY")
            return old_drain(d,*a,**kw)
        old_cancel=IsolatedCancelRecovery.apply;old_cancel_inner=IsolatedCancelRecovery._apply
        def cancel_outer(recovery,**kw):
            if recovery.g is g and selected(kw.get("identity"),kw.get("symbol")) and not self.allow_selected_cancel(recovery,kw):return f"FIXTURE_ORDINAL{self.ordinal}_CANCEL_UNSUPPORTED"
            return old_cancel(recovery,**kw)
        def cancel_inner(recovery,**kw):
            if recovery.g is g and selected(kw.get("identity"),kw.get("symbol")) and not self.allow_selected_cancel(recovery,kw):return f"FIXTURE_ORDINAL{self.ordinal}_CANCEL_UNSUPPORTED"
            return old_cancel_inner(recovery,**kw)
        try:
            with ExitStack() as stack:
                stack.enter_context(patch.object(rt,"reserve_pb1_protection",side_effect=runtime))
                stack.enter_context(patch.object(rt._sell,"reserve_then_complete",side_effect=handoff))
                stack.enter_context(patch.object(g,"reserve_sell",side_effect=gateway))
                stack.enter_context(patch.object(g.claims,"acquire",side_effect=acquire))
                stack.enter_context(patch.object(native_stage,"validate_stage_guard",side_effect=validator))
                stack.enter_context(patch.object(rt._sell_fence,"arm",side_effect=arm))
                for method in ("bind_ack","bind_kr_original_ack","recover_kr_historical_ack","receive"):
                    stack.enter_context(patch.object(rt.receipts.sell,method,side_effect=lower(method)))
                stack.enter_context(patch.object(rt.receipts.sell,"drain",side_effect=drain))
                stack.enter_context(patch.object(IsolatedCancelRecovery,"apply",cancel_outer))
                stack.enter_context(patch.object(IsolatedCancelRecovery,"_apply",cancel_inner))
                yield self
        finally:self._installed=False

    def reserve(self,claim,hp,snapshot,*,other=False,fault=None):
        spec=self.spec;requested=self.requested_qty
        need(self._installed and self.explicit.get() is None and claim.scope==self.scope and claim.item.event.symbol==self.symbol)
        native=self.e.native_args(claim,hp,self.fx.position(requested),spec.tick,other)
        screen=propose_pb1_protection(claim.item,now=self.fx.now,**native)
        if screen.status!="KR_NATIVE_EXACT_STAGE_LEDGER_REQUIRED":
            return HandoffResult("FIXTURE_RETRY_NATIVE_PRIORITY_OR_THRESHOLD:"+screen.status,spec.attempt)
        try:
            with self.g.engine.begin() as c:root,leg,h=self.initial(c,claim)
            expected_hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,self.symbol,requested,requested),),
                ledger_rows=(OwnershipWitness(self.scope,self.symbol,"PB1",self.identity.lifecycle_id,requested),),
                broker_snapshot_complete=True,ledger_scope_verified=True)
            need(hp==expected_hp and snapshot==h["snapshot_id"])
            p=self.expected_proof(root,leg,claim.item,snapshot,h["revision"])
            need(self.current(claim.item,datetime.fromisoformat(p.quote_deadline),h))
            guard=self.guard_type(self.scope,self.symbol,self.identity.lifecycle_id,p.native_lifecycle_id,
                p.portfolio_epoch_id,p.contract_sha,p.stage_ledger_digest,"TP1",self.rt._sell.outcomes,self.rt._inbox.events,True)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError,SettlementConflict):
            return HandoffResult("FIXTURE_SELECTED_RETRY_UNPROVEN",spec.attempt)
        ctx=dict(claim=claim,proof=p,guard=guard,snapshot=snapshot,fault=fault)
        token=self.explicit.set(ctx)
        try:
            return self.rt._sell.reserve_then_complete(claim,identity=self.identity,attempt_id=spec.attempt,client_order_key=spec.client,
                qty=requested,writer_term=1,custody_snapshot_id=snapshot,verified_fresh_custody=True,_kr_native_proof=p,_kr_stage_guard=guard)
        except FixtureFinalFence:return HandoffResult("FIXTURE_RETRY_FINAL_NATIVE_QUOTE_FENCED",spec.attempt)
        finally:self.explicit.reset(token)
