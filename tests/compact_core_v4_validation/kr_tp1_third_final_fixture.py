"""Isolated KR TP1 third final2 only: same immutable target, prior actual
two terminal canceled fake legs. No fourth, stage authority or real order.
"""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass,fields
from datetime import datetime,timedelta
from decimal import Decimal
from hashlib import sha256
import json
import sqlalchemy as sa
from trader.compact_core_v4.kr_tp_stage_ledger import KRStageGuard
from trader.compact_core_v4.kr_pb1_native_proposal import KRProtectionProof,propose_pb1_protection,kr_proof_digest
from trader.compact_core_v4.decision_events import Lane
from trader.compact_core_v4.decision_reservation_handoff import HandoffResult
from trader.compact_core_v4.decision_payload import encode,event_identity
from trader.compact_core_v4.holding_ownership import BrokerHolding,OwnershipWitness,verify_holdings
from trader.settlement.core import SettlementConflict,preview_decision,canonical_settlement_key,_evidence_id,ExactKRCumulativeSellObservation
from trader.compact_core_v4.kr_sell_native_amount import NativeKRSellBook,raw_rows_digest,native_kr_book_proof
from trader.settlement.schema import applications,evidence
from trader.execution_state import SemanticActionIdentity
from kr_tp1_selective_fake_execution_fixture import need,TypedFixtureSettlement,TypedFixturePreIO
from kr_tp1_selected_cancel_fixture import ATTEMPT,one,q,cancel_qty
from kr_tp1_selected_retry_fixture import (SPEC,KRRetryProof,KRSelectedRetryFixture,SelectedRetryReceipt,StageSpec)
from kr_tp1_second_partial_cancel_fixture import KRSecondPartialCancelFixture,KRSecondPartialProof
from tp1_common_orderless_continuation import (dump,digest,hash_text,StageTargetRoot,StageAttemptTerminalAudit,
    StageActionAudit,ContinuationCustodyAudit,ContinuationAudit,audit_kr_native_second_cancelled_terminal_fixture,
    audit_kr_native_third_full_terminal_fixture)

KIND="KR_PB1_NATIVE_SELECTIVE_TP1_FINAL_REMAINDER_FIXTURE_V1"
MODE="FINAL_REMAINDER2_FIXTURE_ONLY"
BIND="KR_TYPED_TP1_THIRD_BOUND_FIXTURE_V1"
CUTOFF="KR_TYPED_TP1_THIRD_CURRENT_BOOK_FIXTURE_V1"
THIRD_SPEC=StageSpec("TP1_FINAL_REMAINDER","fixture-kr-tp1-ordinal3","fixture-kr-tp1-ordinal3-client","0000000790","native-tp1-remainder-3")
QUERY="fixture-native-retry-third-current-complete"

@dataclass(frozen=True)
class ThirdCutoffSource:
    event_id:str
    event_digest:str
    started_at:datetime
    observed_at:datetime
    prior_terminal_chain:str
    prior_cancel_sha:str
    prior_first_terminal_chain:str
    query_id:str
    raw_pages_json:str
    raw_pages_digest:str

    def payload(self):
        return dict(kind=CUTOFF,fixture_only=True,actual_source_authenticated=False,event_id=self.event_id,
            event_digest=self.event_digest,started_at=self.started_at.isoformat(),observed_at=self.observed_at.isoformat(),
            prior_terminal_chain=self.prior_terminal_chain,prior_cancel_sha=self.prior_cancel_sha,
            prior_first_terminal_chain=self.prior_first_terminal_chain,query_id=self.query_id,
            raw_pages_json=self.raw_pages_json,raw_pages_digest=self.raw_pages_digest)

    @property
    def sha256(self):return digest(self.payload())

    @property
    def rows(self):return json.loads(self.raw_pages_json)["pages"][0]["rows"]

    def valid(self,root,first,second,item):
        try:
            prior=second.cancel
            need(type(root) is StageTargetRoot and root.valid() and type(first) is StageAttemptTerminalAudit
                and type(second) is StageAttemptTerminalAudit and first.valid(root)
                and second._valid_expected_kind(root,"KR_PB1_NATIVE_SELECTIVE_TP1_REMAINDER_FIXTURE_V1")
                and first.ordinal==1 and second.ordinal==2 and first.state==second.state=="CANCELLED_PARTIAL_FILL"
                and first.filled_qty==2 and second.filled_qty==1 and first.cancel.valid() and prior.valid()
                and self.prior_first_terminal_chain==second.previous_terminal_chain_digest==first.terminal_chain_digest(root)
                and self.prior_terminal_chain==second.terminal_chain_digest(root) and self.prior_cancel_sha==prior.sha256
                and self.event_id==event_identity(item) and self.event_digest==encode(item)[1] and item.lane is Lane.PB1_PROTECTION
                and item.event.scope.market=="KR" and sha256(item.event.scope.account.encode()).hexdigest()==root.identity.account_id
                and item.event.scope.epoch==root.identity.trading_epoch_id and item.event.scope.trading_date==root.identity.trade_date
                and item.event.symbol==root.symbol and item.event.observed_at==self.observed_at
                and prior.observed_at<self.started_at<=self.observed_at and self.observed_at-self.started_at<=timedelta(seconds=10)
                and self.query_id==QUERY and self.query_id not in (prior.query_id,first.cancel.query_id)
                and type(self.raw_pages_json) is str and len(self.raw_pages_json)<=262144
                and hash_text(self.raw_pages_json)==self.raw_pages_digest)
            old=json.loads(prior.raw_pages_json);new=json.loads(self.raw_pages_json)
            need(dump(old)==prior.raw_pages_json and dump(new)==self.raw_pages_json
                and new==old|{"query_id":QUERY} and len(new["pages"])==1 and new["pages"][0]["continuation"]=="END"
                and len(new["pages"][0]["rows"])==6)
            return True
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

@dataclass(frozen=True,kw_only=True)
class KRThirdFinalProof(KRRetryProof):
    prior_first_attempt:str
    prior_first_client:str
    prior_first_fill:int
    prior_first_terminal_chain:str
    prior_first_proof_digest:str
    prior_first_cancel_sha:str
    prior_second_fill:int
    prior_second_proof_digest:str
    attempt_mode:str=MODE
    def payload(self):
        return super().payload()|dict(kind=KIND,attempt_mode=self.attempt_mode,prior_first_attempt=self.prior_first_attempt,
            prior_first_client=self.prior_first_client,prior_first_fill=self.prior_first_fill,
            prior_first_terminal_chain=self.prior_first_terminal_chain,prior_first_proof_digest=self.prior_first_proof_digest,
            prior_first_cancel_sha=self.prior_first_cancel_sha,prior_second_fill=self.prior_second_fill,
            prior_second_proof_digest=self.prior_second_proof_digest)

@dataclass(frozen=True)
class SelectedThirdGuard(KRStageGuard):
    """Separate exact ordinal3 guard, no ordinary stage authority."""

class SelectedThirdSettlement(TypedFixtureSettlement):
    def bind_kr_original_ack(self,**kw):
        if not self.x.retention_matches("ACK",kw):
            raise SettlementConflict("FIXTURE_THIRD_ACK_CONTEXT_UNPROVEN")
        return super().bind_kr_original_ack(**kw)

    def receive(self,**kw):
        x=self.x
        try:
            need(x.retention_matches("RECEIVE",kw) and kw.get("authoritative_fill") is True)
            book=x.retention.get()[1];obs=kw["observation"];raw=book.rows[-1];i=x.identity
            need(type(book) is NativeKRSellBook and book==x.books.get(THIRD_SPEC.stage)
                and list(book.rows[:-1])==x.cutoff.rows and len(book.rows)==7
                and book.rows_sha256==raw_rows_digest(book.rows) and raw["odno"]==THIRD_SPEC.odno
                and q(raw,"ord_qty")==q(raw,"tot_ccld_qty")==2 and q(raw,"rmn_qty")==q(raw,"rjct_qty")==cancel_qty(raw)==0)
            notional=Decimal(raw["tot_ccld_amt"])
            expected=ExactKRCumulativeSellObservation("practice","KR",i.account_id,i.trading_epoch_id,
                i.strategy_owner,i.lifecycle_id,THIRD_SPEC.client,i.trade_date,"KRX",THIRD_SPEC.odno,"SELL",2,2,
                "KIS_ORDER_CUMULATIVE_ACTUAL",raw_rows_digest((raw,)),"KRW",execution_price=notional/2,cumulative_notional=notional)
            need(type(obs) is ExactKRCumulativeSellObservation and obs==expected
                and kw.get("_native_kr_book_proof")==native_kr_book_proof(identity=i,symbol=x.symbol,obs=expected,book=book,raw=None))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
            raise SettlementConflict("FIXTURE_THIRD_RECEIVE_CONTEXT_UNPROVEN") from exc
        return super().receive(**kw)

    def _kr_pb1_attempt_filled_base(self,c,*,identity,physical,attempt,observation,decision,reservation,custody):
        x=self.x
        try:
            ctx=x.atomic_apply.get()
            need(type(x) is KRThirdFinalFixture and c.engine is x.g.engine and c.in_transaction()
                and identity==x.identity and physical==x.physical and attempt==THIRD_SPEC.attempt
                and self.receipt_call.get()==(identity,x.symbol,attempt)
                and ctx is not None and ctx[0] is c and ctx[1]==THIRD_SPEC and ctx[3]==observation
                and ctx[4]==decision==preview_decision(observation))
            rr=one(c,x.g.receipts,digest=ctx[2])
            need(rr is not None and rr["attempt_id"]==attempt and rr["state"]=="PENDING")
            root,(first,second),live,h=x.chain(c,current=False)
            base=first.filled_qty+second.filled_qty
            need(root.target_qty==5 and base==3 and live["a"]["filled_qty_before_attempt"]==base
                and live["a"]["cumulative_filled_qty"]==base and live["a"]["remaining_target_qty"]==2
                and live["t"]["attempt_state"]=="ACKED" and live["r"]==reservation and h==custody
                and live["r"]["filled"]==0 and live["r"]["terminal"] is False and live["obs"]==observation
                and observation.requested_qty==observation.cumulative_qty==decision.qty_delta==2)
            return base
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError) as exc:
            raise SettlementConflict("FIXTURE_THIRD_VERIFIED_BASE_UNPROVEN") from exc

class SelectedThirdReceipt(SelectedRetryReceipt):
    def __init__(self,x):
        super().__init__(x);self.sell=SelectedThirdSettlement(x)

    def bind_sell_ack(self,**kw):
        with self.x.retain_own("ACK",kw):return super().bind_sell_ack(**kw)

    def receive_sell(self,**kw):
        with self.x.retain_own("RECEIVE",kw):return super().receive_sell(**kw)

class KRThirdFinalFixture(KRSelectedRetryFixture):
    proof_type=KRThirdFinalProof
    guard_type=SelectedThirdGuard
    spec=THIRD_SPEC
    requested_qty=2
    ordinal=3
    aggregate_base=3
    proof_kind=KIND
    binding_kind=BIND

    def __init__(self,second):
        need(type(second) is KRSecondPartialCancelFixture and second.cancel2 is not None and second.partial_cap is not None)
        self.second=second;self.e=second.e;self.fx=second.fx;self.g=second.g;self.rt=second.rt
        self.scope=second.scope;self.identity=second.identity;self.symbol=second.symbol
        self.cap=second.partial_cap;self.cancel=second.cancel2;self.balance=second.balance;self.cutoff=None
        self.account=second.account;self.physical=second.physical
        self.meta=sa.MetaData()
        self.bindings=sa.Table("cc_v4_fixture_kr_tp1_ordinal3_binding",self.meta,
            sa.Column("attempt_id",sa.String,primary_key=True),sa.Column("body",sa.Text,nullable=False),sa.Column("digest",sa.String(64),nullable=False))
        self.meta.create_all(self.g.engine)
        self.explicit=ContextVar("selected_kr_tp1_third_explicit",default=None)
        self.legacy=ContextVar("selected_kr_tp1_third_original_safety",default=None)
        self.atomic_apply=ContextVar("selected_kr_tp1_third_atomic_apply",default=None)
        self.retention=ContextVar("selected_kr_tp1_third_retention_only",default=None)
        self.admission=None
        self.io_admission=ContextVar("selected_kr_third_preio_admission",default=None)
        self.closed={};self.acks={};self.books={};self._installed=False
        self.preio=TypedFixturePreIO(self);self.receipts=SelectedThirdReceipt(self);self.manager=self

    def denial_selected(self,i,s):
        # Canonical action aliasing is used only to enlarge the denial fence;
        # all positive original native branches still require exact identity.
        try:
            return (isinstance(i,SemanticActionIdentity) and (i.action_key==self.identity.action_key
                or (str(s).strip()==self.symbol and i.market.strip().upper()=="KR"
                    and i.account_id.strip()==self.identity.account_id and i.strategy_owner.strip().upper()=="PB1"
                    and i.lifecycle_id.strip()==self.identity.lifecycle_id)))
        except (ValueError,TypeError,AttributeError):return False

    def reserve(self,*args,**kw):
        result=super().reserve(*args,**kw)
        if result.status=="LINKED_RESERVED_NOT_DISPATCH_AUTHORIZED":
            # Capture what the actual original committed new attempt bound,
            # only when the full independent prior proof still verifies.
            # Deliberately in-process fixture retention, not production auth.
            try:
                with self.g.engine.begin() as c:
                    _,_,live,_=self.chain(c,current=False)
                    self.admission=(dump(live["p"]),kr_proof_digest(live["p"]))
            except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError,SettlementConflict):
                # The original reservation is already committed. Report a
                # linked HOLD, never pretend it rolled back or arm it.
                self.admission=None
                return HandoffResult("FIXTURE_THIRD_LINKED_ADMISSION_HOLD",THIRD_SPEC.attempt)
        return result

    def complete_preio_roots(self,c,p,r,j):
        # Never arm a committed reservation if the own receipt retention
        # anchor did not survive capture. Full native current/source and
        # prior economic proof remain mandatory under the original writer.
        native=p["_native_payload"]
        need(self.admission==(dump(native),kr_proof_digest(native)))
        super().complete_preio_roots(c,p,r,j)
        self.io_admission.set(self.admission)

    def retention_matches(self,mode,kw):
        ctx=self.retention.get()
        return (ctx is not None and ctx[0]==mode and kw.get("identity")==self.identity and kw.get("symbol")==self.symbol
            and kw.get("attempt_id")==THIRD_SPEC.attempt and (mode=="RECEIVE" or kw.get("client_key")==THIRD_SPEC.client)
            and (mode!="ACK" or kw.get("receipt")==ctx[1]))

    @contextmanager
    def retain_own(self,mode,kw):
        try:
            need(self._installed and self.admission is not None and self.retention.get() is None
                and kw.get("identity")==self.identity and kw.get("symbol")==self.symbol
                and kw.get("attempt_id")==THIRD_SPEC.attempt and kw.get("client_key")==THIRD_SPEC.client)
            if mode=="ACK":
                raw=kw.get("receipt");need(raw is not None and raw==self.acks.get(THIRD_SPEC.stage))
            else:
                need(mode=="RECEIVE" and kw.get("broker_order_no")==THIRD_SPEC.odno)
                raw=kw.get("book");need(raw is not None and raw==self.books.get(THIRD_SPEC.stage))
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError) as exc:
            raise SettlementConflict("FIXTURE_THIRD_ORIGINAL_RETENTION_CONTEXT_UNPROVEN") from exc
        token=self.retention.set((mode,raw))
        try:yield
        finally:self.retention.reset(token)

    def active_matrix(self,c,r,t):
        ctx=self.retention.get()
        if ctx is None or (t["attempt_state"]=="FILLED" and r["terminal"] is True):
            return super().active_matrix(c,r,t)
        a=self.root_action(c);mode=ctx[0]
        need(r["terminal"] is False and r["filled"]==0 and a["active_attempt_id"]==THIRD_SPEC.attempt)
        if mode=="ACK":
            # Original ACK mutates the aggregate. Do not allow it to
            # overwrite a contradictory known prior claim observation.
            for attempt,qty in ((ATTEMPT,2),(SPEC.attempt,1)):
                old=one(c,self.g.attempts,attempt_id=attempt)
                need(old is not None and old["attempt_state"]=="CANCELLED_PARTIAL_FILL"
                    and old["authoritative"] is True and old["cumulative_filled_qty"]==qty)
            need(t["attempt_state"] in ("UNRESOLVED","ACKED"))
            return super().active_matrix(c,r,t)
        # Original receipt retention only sets native mode and writes PENDING.
        # Do not erase a novel late previous fill or require its economic
        # recovery before authentic own book evidence can be retained.
        need(mode=="RECEIVE" and t["attempt_state"]=="ACKED" and t["authoritative"] is True
            and t["cumulative_filled_qty"]==0 and a["action_state"] in ("IN_FLIGHT","UNCERTAIN")
            and r["native_economics_mode"] in (None,"KR_EXACT_CUMULATIVE_V1"))
        return a

    def link(self,c,identity,symbol,attempt,*,require_journal):
        ctx=self.retention.get()
        if ctx is None:return super().link(c,identity,symbol,attempt,require_journal=require_journal)
        need(identity==self.identity and symbol==self.symbol and attempt==THIRD_SPEC.attempt and require_journal is True)
        self.locked(c)
        live=self.local_retry(c,terminal=THIRD_SPEC.stage in self.closed)
        p=live["p"]
        need(self.admission==(dump(p),kr_proof_digest(p)) and live["j"] is not None and self._installed)
        if live["t"]["attempt_state"]=="FILLED":
            # Existing terminal same-digest uses the full historical proof.
            return super().link(c,identity,symbol,attempt,require_journal=True)
        return live["projected"],live["item"],live["r"],live["j"]

    def current(self,item,deadline,custody=None):
        try:
            if self.preio.checked.get() is not None:
                # Final local check AFTER original last SQL: no new query,
                # no send if the retained original own anchor disappeared.
                need(self.admission is not None and self.admission==self.io_admission.get())
            need(type(self.cutoff) is ThirdCutoffSource and self.cutoff.event_id==event_identity(item)
                and self.cutoff.event_digest==encode(item)[1] and self.cutoff.observed_at==item.event.observed_at
                and self.fx.ws_gate.is_event_current(self.fx.ws_owner,item.event) and self.e.current(item,deadline,custody))
            return custody is None or self.raw_balance_current(custody,2)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError):return False

    def initial(self,c,claim=None):
        h=self.locked(c);self.current_inventory(c,h,2)
        root,first,second,sp,act,custody=self.second.remaining_evidence(c)
        def exact_second(r,f,s,p):
            return self.second.remaining_evidence(c)==(r,f,s,p,act,custody)
        audit=audit_kr_native_second_cancelled_terminal_fixture(root=root,legs=(first,second),action=act,custody=custody,
            second_proof=sp,verify_root=lambda r:r==root,verify_attempt=lambda r,l:r==root and l in (first,second),
            verify_current=lambda r,ls,a,hh:self.second.remaining_evidence(c)==(r,ls[0],ls[1],sp,a,hh),
            verify_actual_second_proof=exact_second)
        need((audit.status,audit.confirmed_stage_fill,audit.remaining_target,audit.diagnostic_qty,
            audit.order_authorized,audit.stage_completed)==("REMAINDER_AUDIT_ONLY",3,2,2,False,False)
            and not c.execute(sa.select(self.bindings).limit(1)).first())
        if claim is not None:
            need(claim.scope==self.scope and claim.item.event.symbol==self.symbol and claim.item.event.observed_at>=self.balance.observed_at
                and type(self.cutoff) is ThirdCutoffSource and self.cutoff.valid(root,first,second,claim.item))
        return root,(first,second),h

    def predecessor(self,root,legs,item,snapshot,revision):
        first,second=legs
        need(type(self.cutoff) is ThirdCutoffSource and self.cutoff.valid(root,first,second,item)
            and type(revision) is int and revision>self.cancel.custody_revision+1
            and type(snapshot) is str and snapshot!=self.cancel.custody_snapshot_id)
        return digest(dict(kind="KR_TYPED_TP1_THIRD_PREDECESSOR_FIXTURE_V1",root_target=root.target_digest,
            root_candidate=root.candidate_sha,root_legacy=root.legacy_sha,first_chain=first.terminal_chain_digest(root),
            second_chain=second.terminal_chain_digest(root),cutoff_sha=self.cutoff.sha256,
            scope=dict(market="KR",account=root.identity.account_id,epoch=self.scope.epoch,date=self.scope.trading_date.isoformat(),
            cycle=self.identity.lifecycle_id,symbol=self.symbol),event_id=event_identity(item),event_digest=encode(item)[1],
            snapshot=snapshot,revision=revision,ordinal=3,remaining=2))

    def pure_legacy(self,item,root,legs,snapshot,revision,*,other=False):
        hp=verify_holdings(scope=self.scope,broker_rows=(BrokerHolding(self.scope,self.symbol,2,2),),
            ledger_rows=(OwnershipWitness(self.scope,self.symbol,"PB1",self.identity.lifecycle_id,2),),
            broker_snapshot_complete=True,ledger_scope_verified=True)
        args=dict(holdings=hp,position=self.fx.position(2),contract=self.fx.base,stage_states={},native_tick_id=THIRD_SPEC.tick,
            native_mark=float(item.quote.bid),native_price_field="bid",now=item.event.observed_at,max_quote_age=timedelta(seconds=5),
            verified_quote_owner=True,verified_native_policy=True,verified_stage_state=True,unresolved_sell=False,
            other_safety_exit=other,order_type="MARKET")
        initial=propose_pb1_protection(item,**args)
        if initial.status!="KR_NATIVE_EXACT_STAGE_LEDGER_REQUIRED":return initial
        return propose_pb1_protection(item,**args,stage_ledger_digest=self.predecessor(root,legs,item,snapshot,revision))

    def expected_proof(self,root,legs,item,snapshot,revision):
        first,second=legs
        legacy=self.pure_legacy(item,root,legs,snapshot,revision).proof
        need(type(legacy) is KRProtectionProof and legacy.identity==self.identity and legacy.reason=="KR_TAKE_PROFIT_TP1"
            and legacy.stage=="KR_US_TP1" and legacy.holding==legacy.orderable==2 and legacy.qty==1
            and legacy.contract_sha==root.legacy_sha==self.fx.base["sha256"])
        args={f.name:getattr(legacy,f.name) for f in fields(KRProtectionProof)};args["qty"]=2
        return self.proof_type(**args,ordinal=3,root_target_qty=5,root_target_digest=root.target_digest,
            candidate_contract_sha=root.candidate_sha,original_buy_enrollment=root.original_buy_enrollment,
            original_buy_receipt=root.original_buy_receipt,first_event_id=root.first_event_id,first_event_digest=root.first_event_digest,
            prior_attempt=second.attempt_id,prior_client=second.client_key,prior_fill=3,prior_cancel_sha=second.cancel.sha256,
            prior_terminal_chain=second.terminal_chain_digest(root),prior_first_attempt=first.attempt_id,prior_first_client=first.client_key,
            prior_first_fill=2,prior_first_terminal_chain=first.terminal_chain_digest(root),prior_first_proof_digest=first.stage_proof_digest,
            prior_first_cancel_sha=first.cancel.sha256,prior_second_fill=1,prior_second_proof_digest=second.stage_proof_digest,
            cutoff_sha=self.cutoff.sha256,cutoff_json=dump(self.cutoff.payload()),native_tick_id=THIRD_SPEC.tick,
            legacy_proposal_json=dump(legacy.payload()),legacy_proposal_digest=kr_proof_digest(legacy.payload()),attempt_id=THIRD_SPEC.attempt,
            client_key=THIRD_SPEC.client,custody_snapshot_id=snapshot,custody_revision=revision,writer_term=1)

    def root_action(self,c):
        g=self.g;i=self.identity;a=one(c,g.actions,action_key=i.action_key)
        need(a is not None and a["env"]=="practice" and a["market"]=="KR" and a["account_id"]==i.account_id
            and a["trading_epoch_id"]==self.scope.epoch and a["trade_date"]==self.scope.trading_date
            and a["strategy_owner"]=="PB1" and a["lifecycle_id"]==i.lifecycle_id
            and a["action"]==i.action and a["action_instance"] is None and a["target_qty"]==5
            and a["filled_qty_before_attempt"]==3
            and c.execute(sa.select(g.attempts.c.attempt_id).where(g.attempts.c.action_key==i.action_key)
                .order_by(g.attempts.c.attempt_no)).scalars().all()==[ATTEMPT,SPEC.attempt,THIRD_SPEC.attempt])
        return a

    def prior_rows(self,spec):
        need(spec==THIRD_SPEC and type(self.cutoff) is ThirdCutoffSource)
        return self.cutoff.rows

    def capture_cutoff(self,claim,*,read_book):
        need(self.cutoff is None and claim.scope==self.scope and claim.item.event.symbol==self.symbol and callable(read_book))
        with self.g.engine.begin() as c:root,(first,second),h=self.initial(c)
        started=self.fx.now
        raw=read_book(scope=self.scope,symbol=self.symbol,all_exchanges=True)
        observed=self.fx.now
        need(type(raw) is bytes and 0<len(raw)<=262144)
        body=raw.decode("utf-8");parsed=json.loads(body)
        need(dump(parsed)==body and type(parsed) is dict)
        candidate=ThirdCutoffSource(event_identity(claim.item),encode(claim.item)[1],started,observed,
            second.terminal_chain_digest(root),second.cancel.sha256,first.terminal_chain_digest(root),
            parsed["query_id"],body,hash_text(body))
        need(candidate.valid(root,first,second,claim.item));self.cutoff=candidate
        return candidate

    def chain(self,c,*,current=False):
        h=self.locked(c);terminal=THIRD_SPEC.stage in self.closed
        live=self.local_retry(c,terminal=terminal)
        with self.second.exact_third_prior(c,live["a"],live["own"]):
            root,first,old,_=self.second.chain(c,current=False)
            second=self.second.second_leg(c,root,first,old)
        p=live["p"];item=live["item"];legs=(first,second)
        need(self.expected_proof(root,legs,item,p["custody_snapshot_id"],p["custody_revision"]).payload()==p)
        if current:
            self.current_inventory(c,h,2)
            need(live["t"]["attempt_state"] in ("CREATED","UNRESOLVED") and not live["r"]["terminal"] and live["r"]["filled"]==0
                and live["obs"] is None and one(c,self.g.ack_bindings,attempt_id=THIRD_SPEC.attempt) is None
                and h["snapshot_id"]==p["custody_snapshot_id"] and h["revision"]==p["custody_revision"]
                and self.current(item,datetime.fromisoformat(p["quote_deadline"]),h))
        return root,legs,live,h

    def third_leg(self,c,root,first,second,live):
        cap=self.closed[THIRD_SPEC.stage];obs=live["obs"];p=live["p"];item=live["item"];j=live["j"]
        need(live["t"]["attempt_state"]=="FILLED" and live["r"]["terminal"] is True and obs is not None and obs.cumulative_qty==2)
        ack=one(c,self.g.ack_bindings,attempt_id=THIRD_SPEC.attempt);rr=one(c,self.g.receipts,digest=cap.receipt)
        app=one(c,applications,settlement_key=canonical_settlement_key(obs));ev=one(c,evidence,evidence_id=_evidence_id(obs))
        need(ack is not None and rr is not None and rr["state"]=="APPLIED" and app is not None and ev is not None
            and cap.receipt==rr["digest"] and cap.snapshot==p["custody_snapshot_id"] and cap.revision==p["custody_revision"]+1)
        ed=digest(dict(receipt=cap.receipt,native_proof=rr["native_kr_book_proof"]["digest"],settlement_key=app["settlement_key"],
            evidence_id=ev["evidence_id"],qty=2,notional=str(int(obs.cumulative_notional)),row_digest=obs.evidence_digest))
        terminal=digest(dict(kind="KR_THIRD_NATIVE_FULL_TERMINAL_FIXTURE",receipt=cap.receipt,book=cap.book.rows_sha256,
            observed=cap.observed.isoformat(),snapshot=cap.snapshot,revision=cap.revision,ack=ack["native_receipt_digest"]))
        return StageAttemptTerminalAudit(3,THIRD_SPEC.attempt,THIRD_SPEC.client,self.identity.action_key,root.target_digest,
            second.terminal_chain_digest(root),self.scope.trading_date,"KRX",THIRD_SPEC.odno,2,2,obs.cumulative_notional,
            "FILLED",kr_proof_digest(p),KIND,p["event_id"],p["event_digest"],item.event.observed_at,
            datetime.fromisoformat(j["kr_native_intent"]["submitted_at"]),ack["native_receipt_digest"],
            digest(dict(intent=j["kr_native_intent"],token=j["token_digest"],status=j["status"])),cap.receipt,ed,
            terminal,cap.observed,cap.snapshot,cap.revision,None)

    def terminal_evidence(self,c):
        root,(first,second),live,h=self.chain(c,current=False);self.current_inventory(c,h,0)
        third=self.third_leg(c,root,first,second,live);cap=self.closed[THIRD_SPEC.stage]
        need(h["revision"]>cap.revision and h["snapshot_id"]!=cap.snapshot and self.balance.observed_at>cap.observed)
        with self.second.exact_third_prior(c,live["a"],live["own"]):
            _,_,old,_=self.second.chain(c,current=False)
        op=old["p"];sp=self.second.expected_proof(root,first,old["item"],op["custody_snapshot_id"],op["custody_revision"])
        p=live["p"];proof=self.expected_proof(root,(first,second),live["item"],p["custody_snapshot_id"],p["custody_revision"])
        a=live["a"];bp=h["account_source_proof"]
        act=StageActionAudit(a["action_key"],a["target_qty"],a["cumulative_filled_qty"],a["remaining_target_qty"],
            a["filled_qty_before_attempt"],a["active_attempt_id"],a["action_state"],a["trade_date"])
        custody=ContinuationCustodyAudit("KR",self.identity.account_id,self.scope.epoch,self.identity.lifecycle_id,self.symbol,
            h["snapshot_id"],h["revision"],h["holding"],h["orderable"],self.balance.observed_at,self.fx.now,timedelta(seconds=30),
            False,False,True,0,bp["source_digest"])
        return root,first,second,third,sp,proof,act,custody

    def read_terminal(self):
        try:
            with self.g.engine.begin() as c:
                root,first,second,third,sp,proof,act,custody=self.terminal_evidence(c)
                def native_second(r,f,s,p):
                    rr,ff,ss,tt,pp,qq,aa,hh=self.terminal_evidence(c)
                    return (rr,ff,ss,pp,tt,qq,aa,hh)==(r,f,s,p,third,proof,act,custody)
                def native_third(r,f,s,t,p,q):
                    return self.terminal_evidence(c)==(r,f,s,t,p,q,act,custody)
                return audit_kr_native_third_full_terminal_fixture(root=root,legs=(first,second,third),action=act,custody=custody,
                    second_proof=sp,third_proof=proof,verify_root=lambda r:r==root,verify_attempt=lambda r,l:r==root and l in (first,second,third),
                    verify_current=lambda r,ls,a,h:self.terminal_evidence(c)==(r,*ls,sp,proof,a,h),
                    verify_actual_second_proof=native_second,verify_actual_third_proof=native_third)
        except (ValueError,TypeError,KeyError,AttributeError,ArithmeticError,sa.exc.SQLAlchemyError,SettlementConflict):
            return ContinuationAudit("FIXTURE_THIRD_TERMINAL_UNPROVEN")
